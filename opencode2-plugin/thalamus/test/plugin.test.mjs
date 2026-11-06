import assert from "node:assert/strict";
import { test } from "node:test";
import { DELIVERY_KEY, createThalamus, setupWith, toolResult } from "../index.mjs";
import { installRouting } from "../routing.mjs";

// A stand-in module endpoint: answers each route from `routes`, recording every call.
function module(routes) {
  const calls = [];
  return {
    calls,
    async call(path, body) {
      calls.push({ path, body });
      const answer = routes[path];
      return typeof answer === "function" ? answer(body) : answer;
    },
  };
}

// A stand-in for one folder's plugin context: its tool registry and its hooks.
function context() {
  const registered = new Map();
  const hooks = new Map();
  let reloads = 0;
  const ctx = {
    registered,
    hooks,
    get reloads() { return reloads; },
    rows: [],
    session: {
      async hook(name, callback) { hooks.set(name, callback); return { dispose: async () => {} }; },
      async context() { return ctx.rows; },
    },
    permission: {
      async hook(name, callback) { hooks.set(`permission.${name}`, callback); return { dispose: async () => {} }; },
    },
    tool: {
      async hook(name, callback) { hooks.set(`tool.${name}`, callback); return { dispose: async () => {} }; },
      async transform(callback) {
        callback({
          get: (name) => registered.get(name),
          remove: (name) => registered.delete(name),
          add: (tool) => registered.set(tool.name, tool),
        });
        return { dispose: async () => {} };
      },
      async reload() { reloads += 1; },
    },
  };
  return ctx;
}

const schema = { type: "object", properties: { path: { type: "string" } } };
const plan = {
  managed: true,
  generation: 1,
  system_text: "You are the plan's agent.",
  tools: [{ name: "board", description: "The board.", input_schema: schema }],
};

test("a prompt registers the plan's tools once, top level", async () => {
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  const delivered = { sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } };
  await thalamus.prompt(ctx, delivered);
  assert.ok(ctx.registered.has("board"));
  assert.equal(ctx.registered.get("board").options.codemode, false);
  assert.equal(ctx.reloads, 1);
  await thalamus.prompt(ctx, delivered);
  assert.equal(ctx.reloads, 1);
});

// A tool registry that works as OpenCode 2.2.3's does: each registration is a callback
// the server applies, in the order they were added, whenever it builds its tool list,
// until the registration is disposed. `fail(step)` makes the next `transform` or
// `reload` throw once.
function layered() {
  const ctx = context();
  const layers = new Set();
  const failing = new Set();
  let transforms = 0;
  let reloads = 0;
  ctx.tool.transform = async (callback) => {
    transforms += 1;
    // OpenCode answers a moment later, so registrations started together overlap.
    await new Promise((resolve) => setTimeout(resolve, 1));
    if (failing.delete("transform")) throw new Error("transient transform failure");
    const layer = { callback };
    layers.add(layer);
    return { layer, dispose: async () => { layers.delete(layer); } };
  };
  ctx.tool.reload = async () => {
    reloads += 1;
    if (failing.delete("reload")) throw new Error("transient reload failure");
  };
  ctx.layers = layers;
  ctx.fail = (step) => failing.add(step);
  // The tools the server offers now, by name.
  ctx.offered = () => {
    const tools = new Map();
    const editor = { get: (name) => tools.get(name), remove: (name) => tools.delete(name), add: (tool) => tools.set(tool.name, tool) };
    for (const { callback } of layers) callback(editor);
    return tools;
  };
  return Object.defineProperties(ctx, {
    transforms: { get: () => transforms },
    reloads: { get: () => reloads },
  });
}

const delivered = (sessionID = "ses_1") =>
  ({ sessionID, prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });

test("a registration that failed is tried again by the next prompt, and its run's request goes on", async () => {
  const ctx = layered();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan, "/oc2/step/refused": {} }).call });
  ctx.fail("transform");
  await assert.rejects(thalamus.prompt(ctx, delivered()), /transient transform failure/);
  assert.equal(ctx.offered().size, 0);
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 2, "the same tools are registered again");
  assert.equal(ctx.reloads, 1);
  assert.ok(ctx.offered().has("board"));
  await thalamus.context(ctx, { sessionID: "ses_1", tools: Object.fromEntries(ctx.offered()) });
});

test("a replacement that fails part way keeps the registration in effect until one is in place", async () => {
  const ctx = layered();
  let surface = plan;
  const thalamus = createThalamus({ call: module({ "/oc2/surface": () => surface }).call });
  await thalamus.prompt(ctx, delivered());
  const [first] = ctx.layers;
  surface = { ...plan, tools: [{ ...plan.tools[0], description: "The new board." }] };
  ctx.fail("reload");
  await assert.rejects(thalamus.prompt(ctx, delivered()), /transient reload failure/);
  assert.ok(ctx.layers.has(first), "the registration in effect was removed before its replacement was in place");
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 3, "the changed tool is registered again");
  assert.equal(ctx.layers.size, 1, "the replaced and the failed registrations are removed");
  assert.ok(!ctx.layers.has(first));
  assert.equal(ctx.offered().get("board").description, "The new board.");
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 3, "once in place, the same tools aren't registered again");
});

test("two sessions' prompts at once each leave the other's tools registered", async () => {
  const ctx = layered();
  const surfaces = {
    ses_1: plan,
    ses_2: { ...plan, tools: [{ name: "wiki", description: "The wiki.", input_schema: schema }] },
  };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": (body) => surfaces[body.session_id] }).call });
  await Promise.all([thalamus.prompt(ctx, delivered("ses_1")), thalamus.prompt(ctx, delivered("ses_2"))]);
  assert.deepEqual([...ctx.offered().keys()].sort(), ["board", "wiki"]);
  assert.equal(ctx.layers.size, 1);
});

test("each request carries exactly the plan's system text and its own tool definitions", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  const event = {
    sessionID: "ses_1",
    system: [{ type: "text", text: "OpenCode's own prompt" }],
    tools: { board: { description: "another session's board", input: {} }, execute: {}, shell: {} },
  };
  await thalamus.context(context(), event);
  assert.deepEqual(event.system, [{ type: "text", text: plan.system_text }]);
  assert.deepEqual(event.tools, { board: { description: "The board.", input: schema } });
});

test("a plan without system text sends none, never OpenCode's own prompt", async () => {
  const bare = { ...plan, system_text: null };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": bare }).call });
  const event = {
    sessionID: "ses_1",
    system: [{ type: "text", text: "OpenCode's own prompt" }, { type: "text", text: "# Your Model" }],
    tools: { board: {} },
  };
  await thalamus.context(context(), event);
  assert.deepEqual(event.system, []);
});

test("a request missing a plan tool is refused, and the tool is registered for the next", async () => {
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  await assert.rejects(thalamus.context(ctx, { sessionID: "ses_1", tools: { execute: {} } }),
    { code: "thalamus_plan_tools_unregistered" });
  assert.ok(ctx.registered.has("board"));
});

test("a request the plugin refuses is reported to the module with its reason", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/step/refused": {} });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_1", tools: { execute: {} } }),
    { code: "thalamus_plan_tools_unregistered" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body),
    [{ session_id: "ses_1", reason: "thalamus_plan_tools_unregistered", detail: "thalamus_plan_tools_unregistered" }]);
});

test("a refusal the module made itself isn't reported back", async () => {
  const endpoint = module({
    "/oc2/surface": () => { throw Object.assign(new Error("x"), { code: "compaction_unavailable" }); },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_1", tools: {} }),
    { code: "compaction_unavailable" });
  assert.ok(!endpoint.calls.some((c) => c.path === "/oc2/step/refused"));
});

test("a session the module doesn't host is refused", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": { managed: false } }).call });
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_x", tools: {} }),
    { code: "thalamus_session_not_hosted" });
});

test("only the plan's tools run", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  await thalamus.context(context(), { sessionID: "ses_1", tools: { board: {} } });
  thalamus.gate({ sessionID: "ses_1", tool: "board" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_1", tool: "shell" }), { code: "tool_not_selected" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_2", tool: "board" }), { code: "tool_not_selected" });
});

test("an offered plan change is confirmed once applied", async () => {
  const endpoint = module({
    "/oc2/surface": { ...plan, generation: 2, install: true },
    "/oc2/surface/confirm": { generation: 2 },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.context(context(), { sessionID: "ses_1", tools: { board: {} } });
  assert.deepEqual(endpoint.calls.at(-1),
    { path: "/oc2/surface/confirm", body: { session_id: "ses_1", generation: 2, verified: true } });
});

test("a plan change that can't be installed is reported, and a required one stops the run", async () => {
  const offer = { ...plan, generation: 3, install: true, required: true };
  const endpoint = module({
    "/oc2/surface": offer,
    // The module's answer to a failed required change names why the run must stop.
    "/oc2/surface/confirm": { generation: 2, abort: "host_relaunch_failed" },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_1", tools: { execute: {} } }),
    { code: "host_relaunch_failed" });
  assert.deepEqual(endpoint.calls.at(-1), {
    path: "/oc2/surface/confirm",
    body: { session_id: "ses_1", generation: 3, verified: false, reason: "plan_tools_unregistered" },
  });
});

test("typed text passes the pre-user hooks; the runner's deliveries don't", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/pre_user": { blocks: ["[12:00] hello"] } });
  const thalamus = createThalamus({ call: endpoint.call });
  const typed = { sessionID: "ses_1", prompt: { text: "hello" } };
  await thalamus.prompt(context(), typed);
  assert.equal(typed.prompt.text, "[12:00] hello");
  const delivered = { sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } };
  await thalamus.prompt(context(), delivered);
  assert.equal(delivered.prompt.text, "hi");
  assert.equal(endpoint.calls.filter((call) => call.path === "/oc2/pre_user").length, 1);
});

test("a hook planned to refuse refuses the typed message", async () => {
  const thalamus = createThalamus({
    call: module({ "/oc2/surface": plan, "/oc2/pre_user": { refused: "pre_user_unavailable" } }).call,
  });
  await assert.rejects(thalamus.prompt(context(), { sessionID: "ses_1", prompt: { text: "x" } }),
    { code: "pre_user_unavailable" });
});

test("typed text is refused when the module can't be asked for its pre-user hooks", async () => {
  const timedOut = Object.assign(new Error("The operation timed out."), { name: "TimeoutError" });
  const refusedByHttp = Object.assign(new Error("module_http_502"), { code: "module_http_502" });
  for (const cause of [timedOut, refusedByHttp]) {
    const errors = [];
    const endpoint = module({ "/oc2/surface": plan, "/oc2/pre_user": () => { throw cause; } });
    const thalamus = createThalamus({ call: endpoint.call, onError: (error) => errors.push(error) });
    await assert.rejects(thalamus.prompt(context(), { sessionID: "ses_1", prompt: { text: "typed" } }),
      { code: "pre_user_unavailable" });
    assert.deepEqual(errors, [cause], "the transport failure is reported");
    // The runner's own deliveries passed the hooks when written, so they never ask.
    const delivered = { sessionID: "ses_1", prompt: { text: "sent" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } };
    await thalamus.prompt(context(), delivered);
    assert.equal(endpoint.calls.filter((call) => call.path === "/oc2/pre_user").length, 1);
  }
});

test("a folder whose plugin can't reach the module refuses every request", async () => {
  const ctx = context();
  await Promise.all(setupWith(ctx, () => { throw Object.assign(new Error("x"), { code: "invalid_launch_settings" }); }));
  for (const name of ["context", "prompt", "title", "generate"]) assert.ok(ctx.hooks.has(name), name);
  assert.throws(() => ctx.hooks.get("context")({ sessionID: "ses_1", tools: {} }), { code: "invalid_launch_settings" });
  assert.throws(() => ctx.hooks.get("tool.execute.before")({ sessionID: "ses_1", tool: "board" }),
    { code: "invalid_launch_settings" });
});

test("a permission prompt is answered no, with a reason, never left waiting", async () => {
  for (const broken of [false, true]) {
    const ctx = context();
    const connect = broken
      ? () => { throw Object.assign(new Error("x"), { code: "thalamus_unavailable" }); }
      : () => module({}).call;
    await Promise.all(setupWith(ctx, connect));
    const evaluate = ctx.hooks.get("permission.evaluate");
    assert.ok(evaluate, "no permission rule registered");
    const asked = { sessionID: "ses_1", action: "doom_loop", resources: ["bash_watch"], effect: "ask" };
    evaluate(asked);
    assert.equal(asked.effect, "deny", `a prompt would wait unseen (module ${broken ? "unreachable" : "reachable"})`);
    assert.match(asked.message, /doom_loop needs approval/);
    // A decision OpenCode already made stands.
    for (const effect of ["allow", "deny"]) {
      const decided = { sessionID: "ses_1", action: "edit", resources: ["a"], effect };
      evaluate(decided);
      assert.equal(decided.effect, effect);
      assert.equal(decided.message, undefined);
    }
  }
});

test("tool results take OpenCode 2's content shape", () => {
  assert.deepEqual(toolResult("done"), { content: "done" });
  assert.deepEqual(toolResult({ output: "ok" }), { content: "ok" });
  assert.deepEqual(toolResult({ content: [
    { type: "text", text: "a" },
    { type: "image", data: "AAAA", mimeType: "image/png" },
  ] }), { content: [
    { type: "text", text: "a" },
    { type: "file", uri: "data:image/png;base64,AAAA", mime: "image/png" },
  ] });
});

test("a request carries the module's rides after their calls' results", async () => {
  const ctx = context();
  ctx.rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", finish: "tool-calls", content: [{ type: "tool", id: "call_1" }] },
  ];
  // A session with no compaction plan gets its rides as a rides-only plan: the tool part
  // at position 0 of `msg_a` carries one.
  const ride_plan = { items: [{ item: "entry", ordinal: 2, mid: "msg_a", parts: [{ id: "0", prefix: false, rides: [
    { index: 0, sender: "notifier", send_id: "reminder-1", forms: ["tool_result"], text: "Remember to reduce.", text_bytes: 19 },
  ] }] }] };
  const surface = { ...plan, ride_plan };
  const endpoint = module({ "/oc2/surface": surface });
  const thalamus = createThalamus({ call: endpoint.call });
  const result = { type: "text", value: "file contents" };
  const event = {
    sessionID: "ses_1",
    tools: { board: {} },
    messages: [
      { role: "user", content: "go" },
      { role: "assistant", content: [{ type: "tool-call", id: "call_1" }] },
      { role: "tool", content: [{ type: "tool-result", id: "call_1", result }] },
    ],
  };
  await thalamus.context(ctx, event);
  assert.deepEqual(event.messages[2].content[0].result, { type: "text", value: "file contents\n\nRemember to reduce." });
  assert.deepEqual(result, { type: "text", value: "file contents" }, "OpenCode's own result object is never changed");
  assert.equal(endpoint.calls.find((c) => c.path === "/oc2/surface").body.step, true);
});

test("a request names its model, and the module's turn notes reach the routing accessor", async () => {
  installRouting(async () => ({}));
  const notes = [{ after_tool_use_id: "toolu_1", text: "Reduce your context." }];
  let answer = { ...plan, turn_notes: notes };
  const endpoint = module({ "/oc2/surface": () => answer });
  const thalamus = createThalamus({ call: endpoint.call });
  const event = { sessionID: "ses_notes", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
    messages: [{ role: "user", content: "go" }] };
  await thalamus.context(context(), event);
  assert.equal(endpoint.calls.find((c) => c.path === "/oc2/surface").body.model, "claude-opus-5-5");
  const handle = globalThis[Symbol.for("cortexkit.routing")]("ses_notes");
  assert.deepEqual(handle.turn_notes(), notes);
  assert.equal(event.messages.length, 1, "a note is never a message the plugin adds");
  // The next request's answer lists the session's notes afresh: none, here.
  answer = plan;
  await thalamus.context(context(), { ...event, tools: { board: {} } });
  assert.deepEqual(handle.turn_notes(), []);
});

test("each rendered request reports its timing once, after the hook returns and without waiting on the report", async () => {
  let clock = 1_000;
  const endpoint = module({
    // The module's answer takes 30 ms, a wait on the compaction provider included.
    "/oc2/surface": (body) => { if (body.step) clock += 30; return { ...plan, view_version: 4 }; },
    // A report the module never answers.
    "/oc2/step/rendered": () => new Promise(() => {}),
    "/oc2/step/refused": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, now: () => clock });
  const event = { sessionID: "ses_1", tools: { board: {} }, messages: [{ role: "user", content: "hi" }, { role: "assistant", content: "yes" }] };
  await thalamus.context(context(), event);
  const reports = () => endpoint.calls.filter((c) => c.path === "/oc2/step/rendered").map((c) => c.body);
  assert.deepEqual(reports(), [], "the report goes out after the hook has returned");
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.deepEqual(reports(), [{ session_id: "ses_1", elapsed_ms: 30, wait_ms: 30, entries: 2, view_version: 4, cached: false }]);
  // A request the plugin refuses isn't a rendered request: it reports no timing.
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_1", tools: {} }));
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(reports().length, 1);
});


test("a tool call still running in the module is asked for again until it settles, and is stopped by its key", async () => {
  const ctx = context();
  let waits = 0;
  const endpoint = module({
    "/oc2/surface": plan,
    "/oc2/tools/execute": { pending: true },
    "/oc2/tools/wait": () => (waits === -Infinity ? pending() : ++waits < 3 ? { pending: true }
      : { result: { outcome: "completed", result: { content: [{ type: "text", text: "consented" }] } } }),
    "/oc2/tools/cancel": () => { stopped = true; return { accepted: true }; },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.prompt(ctx, { sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
  const board = ctx.registered.get("board");
  const result = await board.execute({ path: "a" }, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
  assert.deepEqual(JSON.stringify(result).includes("consented"), true);
  const asked = endpoint.calls.filter((c) => c.path.startsWith("/oc2/tools/"));
  assert.deepEqual(asked.map((c) => c.path),
    ["/oc2/tools/execute", "/oc2/tools/wait", "/oc2/tools/wait", "/oc2/tools/wait"]);
  for (const c of asked) assert.equal(c.body.call_key, "msg_1/call_1");

  // A stop names the call by its key, which is how the module knows a running call.
  const signal = new EventTarget();
  signal.aborted = false;
  endpoint.calls.length = 0;
  // This call stays pending, each answer taking a moment as the module's would.
  let stopped = false;
  waits = -Infinity;
  const pending = () => new Promise((resolve) => setTimeout(() => resolve(stopped ? { result: { outcome: "cancelled" } } : { pending: true }), 1));
  const running = board.execute({ path: "b" }, { sessionID: "ses_1", id: "call_2", messageID: "msg_2", signal });
  await new Promise((resolve) => setTimeout(resolve, 5));
  signal.aborted = true;
  signal.dispatchEvent(new Event("abort"));
  await assert.rejects(running);
  const cancel = endpoint.calls.find((c) => c.path === "/oc2/tools/cancel");
  assert.equal(cancel?.body.call_key, "msg_2/call_2");
});
