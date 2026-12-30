import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type {
  HostContext,
  PermissionEvaluation,
  SessionContext,
  SessionPrompt,
  ToolCallEvent,
  ToolResultPart,
} from "../host.ts";
import { DELIVERY_KEY, createClient, createThalamus, registryKey, restartTriggersOf, setupWith } from "../index.ts";
import { toolResult } from "../tools.ts";
import type { RoutingAccessor } from "../routing.ts";
import { installRouting } from "../routing.ts";
import type { Held } from "../stitch.ts";
import type { ModuleCall } from "../wire.ts";
import { TRUST_ENV, TRUST_ID_ENV } from "../catalog-trust.ts";
import { fake, offeredEvent } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

// A stand-in module endpoint: answers each route from `routes`, recording every call. A
// route's answer is a value, or a function of the call's body.
function module(routes: Record<string, unknown>) {
  const calls: Recorded[] = [];
  return {
    calls,
    routes,
    call: fake<ModuleCall>(async function call(path: string, body: Record<string, unknown>) {
      calls.push({ path, body });
      const answer = routes[path];
      return typeof answer === "function" ? (answer as (body: Record<string, unknown>) => unknown)(body) : answer;
    }),
  };
}

// A plan tool as the plugin registers it with OpenCode.
type Registered = {
  name: string;
  description: string;
  input: unknown;
  options: { codemode: boolean };
  execute(input: unknown, context: unknown): Promise<unknown>;
};
type Editor = { get(name: string): Registered | undefined; remove(name: string): void; add(tool: Registered): void };
type Hook = (event: unknown) => unknown;
type Layer = { callback: (editor: Editor) => void };
// The stand-in context, with what the tests read back from it.
type TestContext = HostContext & {
  registered: Map<string, Registered>;
  hooks: Map<string, Hook>;
  readonly reloads: number;
  rows: unknown[];
};
type LayeredContext = TestContext & {
  layers: Set<Layer>;
  fail(step: "transform" | "reload"): void;
  offered(): Map<string, Registered>;
  readonly transforms: number;
};

// A model request's `context` event and a prompt's `prompt` event, with only the fields
// a test sets.
const request = (event: object) => fake<SessionContext>(offeredEvent(event));
const prompted = (event: object) => fake<SessionPrompt>(event);

// A stand-in for one folder's plugin context: its tool registry and its hooks.
function context(): TestContext {
  const registered = new Map<string, Registered>();
  const hooks = new Map<string, Hook>();
  let reloads = 0;
  const ctx = {
    registered,
    hooks,
    get reloads() { return reloads; },
    rows: [] as unknown[],
    session: {
      async hook(name: string, callback: Hook) { hooks.set(name, callback); return { dispose: async () => {} }; },
      async context() { return ctx.rows; },
    },
    permission: {
      async hook(name: string, callback: Hook) { hooks.set(`permission.${name}`, callback); return { dispose: async () => {} }; },
    },
    tool: {
      async hook(name: string, callback: Hook) { hooks.set(`tool.${name}`, callback); return { dispose: async () => {} }; },
      async transform(callback: (editor: Editor) => void) {
        callback({
          get: (name) => registered.get(name),
          remove: (name) => registered.delete(name),
          // OpenCode keeps a tool under this form of its name (`normalizedName`).
          add: (tool) => registered.set(tool.name.replace(/[^a-zA-Z0-9_-]/g, "_"), tool),
        });
        return { dispose: async () => {} };
      },
      async reload() { reloads += 1; },
    },
  };
  return fake<TestContext>(ctx);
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
  const delivered = prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
  await thalamus.prompt(ctx, delivered);
  assert.ok(ctx.registered.has(registryKey("board")));
  assert.equal(ctx.registered.get(registryKey("board"))!.options.codemode, false);
  assert.equal(ctx.reloads, 1);
  await thalamus.prompt(ctx, delivered);
  assert.equal(ctx.reloads, 1);
});

test("a prompt also registers the tools a pending plan change adds", async () => {
  const ctx = context();
  const added = { name: "notes", description: "The notes.", input_schema: schema };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": { ...plan, register_tools: [added] } }).call });
  const delivered = prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
  await thalamus.prompt(ctx, delivered);
  assert.ok(ctx.registered.has(registryKey("board")));
  assert.ok(ctx.registered.has(registryKey("notes")));
  assert.equal(ctx.reloads, 1);
});

test("an object without properties is registered and offered as a no-argument tool", async () => {
  const input = { type: "object", additionalProperties: false };
  const submit = { type: "object" };
  const surface = { ...plan, tools: [
    { ...plan.tools[0]!, input_schema: input, schema_digest: "a".repeat(64) },
    { name: "submit_result", input_schema: submit },
  ] };
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": surface }).call });
  await thalamus.prompt(ctx, delivered());
  const expected = { type: "object", additionalProperties: false, properties: {} };
  assert.deepEqual(ctx.registered.get(registryKey("board"))!.input, expected);
  const event = request({ sessionID: "ses_1", tools: Object.fromEntries(ctx.registered) });
  await thalamus.context(ctx, event);
  assert.deepEqual(event.tools?.board?.input, expected);
  assert.equal(JSON.stringify(event.tools?.submit_result?.input), '{"type":"object"}');
  assert.deepEqual(input, { type: "object", additionalProperties: false });
});

// A tool registry that works as OpenCode 2.2.3's does: each registration is a callback
// the server applies, in the order they were added, whenever it builds its tool list,
// until the registration is disposed. `fail(step)` makes the next `transform` or
// `reload` throw once.
function layered(): LayeredContext {
  const ctx = context();
  const layers = new Set<Layer>();
  const failing = new Set<string>();
  let transforms = 0;
  let reloads = 0;
  Object.assign(ctx.tool, {
    transform: async (callback: Layer["callback"]) => {
      transforms += 1;
      // OpenCode answers a moment later, so registrations started together overlap.
      await new Promise((resolve) => setTimeout(resolve, 1));
      if (failing.delete("transform")) throw new Error("transient transform failure");
      const layer = { callback };
      layers.add(layer);
      return { layer, dispose: async () => { layers.delete(layer); } };
    },
    reload: async () => {
      reloads += 1;
      if (failing.delete("reload")) throw new Error("transient reload failure");
    },
  });
  const extra = ctx as LayeredContext;
  extra.layers = layers;
  extra.fail = (step) => failing.add(step);
  // The tools the server offers now, by name.
  extra.offered = () => {
    const tools = new Map<string, Registered>();
    const editor: Editor = { get: (name) => tools.get(name), remove: (name) => tools.delete(name), add: (tool) => tools.set(tool.name, tool) };
    for (const { callback } of layers) callback(editor);
    return tools;
  };
  return Object.defineProperties(extra, {
    transforms: { get: () => transforms },
    reloads: { get: () => reloads },
  });
}

const delivered = (sessionID = "ses_1") =>
  prompted({ sessionID, prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });

test("a registration that failed is tried again by the next prompt, and its run's request goes on", async () => {
  const ctx = layered();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan, "/oc2/step/refused": {} }).call });
  ctx.fail("transform");
  await assert.rejects(thalamus.prompt(ctx, delivered()), /transient transform failure/);
  assert.equal(ctx.offered().size, 0);
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 2, "the same tools are registered again");
  assert.equal(ctx.reloads, 1);
  assert.ok(ctx.offered().has(registryKey("board")));
  await thalamus.context(ctx, request({ sessionID: "ses_1", tools: Object.fromEntries(ctx.offered()) }));
});

test("a replacement that fails part way keeps the registration in effect until one is in place", async () => {
  const ctx = layered();
  let surface = plan;
  const thalamus = createThalamus({ call: module({ "/oc2/surface": () => surface }).call });
  await thalamus.prompt(ctx, delivered());
  const [first] = ctx.layers;
  surface = { ...plan, tools: [{ ...plan.tools[0]!, description: "The new board." }] };
  ctx.fail("reload");
  await assert.rejects(thalamus.prompt(ctx, delivered()), /transient reload failure/);
  assert.ok(ctx.layers.has(first!), "the registration in effect was removed before its replacement was in place");
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 3, "the changed tool is registered again");
  assert.equal(ctx.layers.size, 1, "the replaced and the failed registrations are removed");
  assert.ok(!ctx.layers.has(first!));
  assert.equal(ctx.offered().get(registryKey("board"))!.description, "The new board.");
  await thalamus.prompt(ctx, delivered());
  assert.equal(ctx.transforms, 3, "once in place, the same tools aren't registered again");
});

test("two sessions' prompts at once each leave the other's tools registered", async () => {
  const ctx = layered();
  const surfaces: Record<string, unknown> = {
    ses_1: plan,
    ses_2: { ...plan, tools: [{ name: "wiki", description: "The wiki.", input_schema: schema }] },
  };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": (body: Record<string, unknown>) => surfaces[body.session_id as string] }).call });
  await Promise.all([thalamus.prompt(ctx, delivered("ses_1")), thalamus.prompt(ctx, delivered("ses_2"))]);
  assert.deepEqual([...ctx.offered().keys()].sort(), [registryKey("board"), registryKey("wiki")]);
  assert.equal(ctx.layers.size, 1);
});

test("each request carries exactly the plan's system text and its own tool definitions", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  // OpenCode's own tools and a registration under the plain name are offered beside
  // the plugin's; only the plugin's registration goes out, under the plan's name.
  const copy = { description: "another session's board", input: {} };
  const event = fake<SessionContext>({
    sessionID: "ses_1",
    system: [{ type: "text", text: "OpenCode's own prompt" }],
    tools: { [registryKey("board")]: copy, board: { description: "a plain board", input: {} }, execute: {}, shell: {} },
  });
  await thalamus.context(context(), event);
  assert.deepEqual(event.system, [{ type: "text", text: plan.system_text }]);
  assert.deepEqual(event.tools, { board: { description: "The board.", input: schema } });
  // OpenCode offers and dispatches a hook's tool by its copy's identity: a new object
  // under the plan's name would match no registration and be dropped.
  assert.equal(event.tools.board, copy);
});

test("a tool alias and the ordinary name it resembles reach the model as separate tools", async () => {
  const names = ["github_search_code_iFrJ6h", "github_search_code"];
  const tools = names.map((name) => ({ name, description: `The tool ${name}.`, input_schema: schema }));
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": { ...plan, tools } }).call });
  await thalamus.prompt(ctx, prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  assert.equal(ctx.registered.size, names.length);
  const copies = [...ctx.registered].map(([key, { description }]): [string, { description: string; input: object }] =>
    [key, { description, input: {} }]);
  const event = fake<SessionContext>({ sessionID: "ses_1", system: [], tools: Object.fromEntries(copies) });
  await thalamus.context(ctx, event);
  assert.deepEqual(Object.entries(event.tools).map(([name, tool]) => [name, tool.description]),
    names.map((name) => [name, `The tool ${name}.`]));
});

test("the direct after hook renames only the heading of a plan tool's argument error", async () => {
  const ctx = context();
  const endpoint = module({ "/oc2/surface": plan });
  await Promise.all(setupWith(ctx, () => endpoint.call));
  await ctx.hooks.get("context")!(request({ sessionID: "ses_1", tools: { board: {} } }));
  const after = ctx.hooks.get("tool.execute.after");
  assert.ok(after, "no execute.after hook registered");
  const tool = "thalamus_board";
  const body = '\n- path: Missing key\n\nArguments provided:\n{"label":"thalamus_board"}\n\nUpdate the arguments and call the tool again.';
  const original = `Invalid arguments for tool "thalamus_board":${body}`;
  const error = new Error(original);
  const event = { sessionID: "ses_1", tool, status: "error", error };
  const calls = endpoint.calls.length;
  await after(event);
  assert.equal(event.error, error);
  assert.equal(event.error.message, `Invalid arguments for tool "board":${body}`);

  for (const [sessionID, name, message] of [
    ["ses_1", "shell", original],
    ["ses_other", tool, original],
    ["ses_1", tool, `Provider replied: ${original}`],
    ["ses_1", tool, `Invalid arguments for tool "thalamus_other":${body}`],
  ]) {
    const error = new Error(message);
    await after({ sessionID, tool: name, status: "error", error });
    assert.equal(error.message, message);
  }
  const result = { content: original };
  await after({ sessionID: "ses_1", tool, status: "completed", result });
  assert.deepEqual(result, { content: original });
  assert.equal(endpoint.calls.length, calls);
});

test("a plan without system text sends none, never OpenCode's own prompt", async () => {
  const bare = { ...plan, system_text: null };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": bare }).call });
  const event = request({
    sessionID: "ses_1",
    system: [{ type: "text", text: "OpenCode's own prompt" }, { type: "text", text: "# Your Model" }],
    tools: { board: {} },
  });
  await thalamus.context(context(), event);
  assert.deepEqual(event.system, []);
});

test("a request missing a plan tool is refused, and the tool is registered for the next", async () => {
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  await assert.rejects(thalamus.context(ctx, request({ sessionID: "ses_1", tools: { execute: {} } })),
    { code: "thalamus_plan_tools_unregistered" });
  assert.ok(ctx.registered.has(registryKey("board")));
});

test("a request the plugin refuses is reported to the module with its reason", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/step/refused": {} });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: { execute: {} } })),
    { code: "thalamus_plan_tools_unregistered" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body),
    [{ session_id: "ses_1", reason: "thalamus_plan_tools_unregistered", detail: "thalamus_plan_tools_unregistered" }]);
});

test("a refusal the module made itself isn't reported back", async () => {
  const endpoint = module({
    "/oc2/surface": () => { throw Object.assign(new Error("x"), { code: "compaction_unavailable" }); },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: {} })),
    { code: "compaction_unavailable" });
  assert.ok(!endpoint.calls.some((c) => c.path === "/oc2/step/refused"));
});

test("a session the module doesn't host is refused", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": { managed: false } }).call });
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_x", tools: {} })),
    { code: "thalamus_session_not_hosted" });
});

test("a module that failed refuses with its own code, never as a session it doesn't host", async () => {
  const endpoint = module({ "/oc2/surface": { accepted: false, reason: "shim_unavailable" }, "/oc2/step/refused": {} });
  const thalamus = createThalamus({ call: endpoint.call });
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} } })),
    { code: "shim_unavailable" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body.reason), ["shim_unavailable"]);
  await assert.rejects(thalamus.prompt(context(), delivered()), { code: "shim_unavailable" });
  // A confirmation the module failed to record leaves the offered change unconfirmed,
  // so the request doesn't go out as if it were in effect.
  const offering = module({
    "/oc2/surface": { ...plan, generation: 2, install: true },
    "/oc2/surface/confirm": { accepted: false, reason: "shim_unavailable" },
    "/oc2/step/refused": {},
  });
  await assert.rejects(createThalamus({ call: offering.call }).context(context(), request({ sessionID: "ses_1", tools: { board: {} } })),
    { code: "shim_unavailable" });
});

test("a server started on a withdrawn model list sends nothing and tells the module why", async (t) => {
  const folder = mkdtempSync(join(tmpdir(), "catalog-trust-"));
  const path = join(folder, "trust.json");
  const state = (state: string) => writeFileSync(path, JSON.stringify({ format: "cortexkit-catalog-trust/v1", state, id: "a" }));
  process.env[TRUST_ENV] = path;
  process.env[TRUST_ID_ENV] = "a";
  t.after(() => {
    delete process.env[TRUST_ENV];
    delete process.env[TRUST_ID_ENV];
    rmSync(folder, { recursive: true });
  });
  const send = () => fake<object>({ sessionID: "ses_1", request: new Request("https://provider.invalid/", { method: "POST", body: "{}" }) });
  const step = () => request({ sessionID: "ses_1", tools: { board: {} } });

  state("verified");
  const trusted = context();
  await Promise.all(setupWith(trusted, () => module({ "/oc2/surface": plan }).call));
  await trusted.hooks.get("context")!(step());
  await trusted.hooks.get("http.request")!(send());

  // Each server reads the file for itself, so a new one sees the change at once.
  state("withdrawn");
  const endpoint = module({ "/oc2/surface": plan, "/oc2/step/refused": {} });
  const ctx = context();
  await Promise.all(setupWith(ctx, () => endpoint.call));
  await assert.rejects(async () => ctx.hooks.get("context")!(step()), { code: "catalog_withdrawn" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body.reason), ["catalog_withdrawn"]);
  await assert.rejects(async () => ctx.hooks.get("http.request")!(send()), { code: "catalog_withdrawn" });
});

test("a busy module is asked again while the request's wait lasts", async () => {
  // The module answers busy twice, each after waiting 10 s on the session, then serves.
  let clock = 0;
  let busy = 2;
  const endpoint = module({
    "/oc2/surface": () => {
      clock += 10_000;
      return busy-- > 0 ? { accepted: false, reason: busy % 2 ? "session_busy" : "store_busy" } : plan;
    },
    "/oc2/step/refused": {},
    "/oc2/step/rendered": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, now: () => clock });
  const event = request({ sessionID: "ses_1", tools: { board: {} } });
  await thalamus.context(context(), event);
  assert.deepEqual(event.system, [{ type: "text", text: plan.system_text }]);
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/surface").length, 3);
  assert.ok(!endpoint.calls.some((c) => c.path === "/oc2/step/refused"));

  // Busy past the step's wait: the request is refused busy, and the run ends so.
  busy = Infinity;
  endpoint.calls.length = 0;
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} } })),
    { code: /^(session|store)_busy$/ });
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/surface").length, 3, "asked until 30 s had passed");
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").length, 1);
});

test("only the plan's tools run", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} } }));
  thalamus.gate({ sessionID: "ses_1", tool: "board" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_1", tool: "shell" }), { code: "tool_not_selected" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_2", tool: "board" }), { code: "tool_not_selected" });
});

test("a tool removed during the running run goes to the module, which names the removal", async () => {
  const removed = { ...plan, mid_run_removed_tools: ["shell"] };
  let answer: unknown = removed;
  const thalamus = createThalamus({ call: module({ "/oc2/surface": () => answer }).call });
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {}, shell: {} } }));
  thalamus.gate({ sessionID: "ses_1", tool: "shell" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_1", tool: "grep" }), { code: "tool_not_selected" });
  // A later full answer without the list (the run ended) puts the plugin's own gate back.
  answer = plan;
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} } }));
  assert.throws(() => thalamus.gate({ sessionID: "ses_1", tool: "shell" }), { code: "tool_not_selected" });
});

test("an offered plan change is confirmed once applied", async () => {
  const endpoint = module({
    "/oc2/surface": { ...plan, generation: 2, install: true },
    "/oc2/surface/confirm": { generation: 2 },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} } }));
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
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: { execute: {} } })),
    { code: "host_relaunch_failed" });
  assert.deepEqual(endpoint.calls.at(-1), {
    path: "/oc2/surface/confirm",
    body: { session_id: "ses_1", generation: 3, verified: false, reason: "plan_tools_unregistered" },
  });
});

test("typed text passes the pre-user hooks; the runner's deliveries don't", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/pre_user": { blocks: ["[12:00] hello"] } });
  const thalamus = createThalamus({ call: endpoint.call });
  const typed = prompted({ sessionID: "ses_1", prompt: { text: "hello" } });
  await thalamus.prompt(context(), typed);
  assert.equal(typed.prompt.text, "[12:00] hello");
  const delivered = prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
  await thalamus.prompt(context(), delivered);
  assert.equal(delivered.prompt.text, "hi");
  assert.equal(endpoint.calls.filter((call) => call.path === "/oc2/pre_user").length, 1);
});

test("a hook planned to refuse refuses the typed message", async () => {
  const thalamus = createThalamus({
    call: module({ "/oc2/surface": plan, "/oc2/pre_user": { refused: "pre_user_unavailable" } }).call,
  });
  await assert.rejects(thalamus.prompt(context(), prompted({ sessionID: "ses_1", prompt: { text: "x" } })),
    { code: "pre_user_unavailable" });
});

test("typed text is refused when the module can't be asked for its pre-user hooks", async () => {
  const timedOut = Object.assign(new Error("The operation timed out."), { name: "TimeoutError" });
  const refusedByHttp = Object.assign(new Error("module_http_502"), { code: "module_http_502" });
  for (const cause of [timedOut, refusedByHttp]) {
    const errors: unknown[] = [];
    const endpoint = module({ "/oc2/surface": plan, "/oc2/pre_user": () => { throw cause; } });
    const thalamus = createThalamus({ call: endpoint.call, onError: (error) => errors.push(error) });
    await assert.rejects(thalamus.prompt(context(), prompted({ sessionID: "ses_1", prompt: { text: "typed" } })),
      { code: "pre_user_unavailable" });
    assert.deepEqual(errors, [cause], "the transport failure is reported");
    // The runner's own deliveries passed the hooks when written, so they never ask.
    const delivered = prompted({ sessionID: "ses_1", prompt: { text: "sent" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
    await thalamus.prompt(context(), delivered);
    assert.equal(endpoint.calls.filter((call) => call.path === "/oc2/pre_user").length, 1);
  }
});

test("typed text is refused unless the pre-user hooks answered it", async () => {
  // The module failed while asking the hooks, its own deadline passed before they
  // answered, or it answered in a shape the plugin can't apply.
  const unanswered: [unknown, string[]][] = [
    [{ accepted: false, reason: "shim_unavailable" }, ["shim_unavailable"]],
    [{ accepted: false, reason: "session_busy" }, ["session_busy"]],
    [{ blocks: null }, []],
    [{}, []],
    [{ blocks: ["one", "two"] }, []],
  ];
  for (const [answer, logged] of unanswered) {
    const errors: { code?: string }[] = [];
    const endpoint = module({ "/oc2/surface": plan, "/oc2/pre_user": answer });
    const thalamus = createThalamus({ call: endpoint.call, onError: (error) => errors.push(error as { code?: string }) });
    const typed = prompted({ sessionID: "ses_1", prompt: { text: "typed" } });
    await assert.rejects(thalamus.prompt(context(), typed), { code: "pre_user_unavailable" }, JSON.stringify(answer));
    assert.equal(typed.prompt.text, "typed");
    assert.deepEqual(errors.map((error) => error.code), logged, "a module failure's reason is logged");
  }
  // A session the module stopped hosting meanwhile is left alone, as every route leaves it.
  const released = createThalamus({ call: module({ "/oc2/surface": plan, "/oc2/pre_user": { managed: false } }).call });
  await released.prompt(context(), prompted({ sessionID: "ses_1", prompt: { text: "typed" } }));
});

test("a folder whose plugin can't reach the module refuses every request", async () => {
  const ctx = context();
  await Promise.all(setupWith(ctx, () => { throw Object.assign(new Error("x"), { code: "invalid_launch_settings" }); }));
  for (const name of ["context", "prompt", "title", "generate"]) assert.ok(ctx.hooks.has(name), name);
  assert.throws(() => ctx.hooks.get("context")!({ sessionID: "ses_1", tools: {} }), { code: "invalid_launch_settings" });
  assert.throws(() => ctx.hooks.get("tool.execute.before")!({ sessionID: "ses_1", tool: "board" } satisfies ToolCallEvent),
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
    const asked = fake<PermissionEvaluation>({ sessionID: "ses_1", action: "doom_loop", resources: ["bash_watch"], effect: "ask" });
    evaluate(asked);
    assert.equal(asked.effect, "deny", `a prompt would wait unseen (module ${broken ? "unreachable" : "reachable"})`);
    assert.match(asked.message!, /doom_loop needs approval/);
    // A decision OpenCode already made stands.
    for (const effect of ["allow", "deny"]) {
      const decided = fake<PermissionEvaluation>({ sessionID: "ses_1", action: "edit", resources: ["a"], effect });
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

test("a tool result without content gives OpenCode an empty text, never an empty list", () => {
  // From an empty list OpenCode 2.5.1 and 2.6.7 store and send the word `undefined`.
  const empty = { content: [{ type: "text", text: "" }] };
  assert.deepEqual(toolResult({ content: [] }), empty);
  assert.deepEqual(toolResult({ content: [{ type: "text", text: "" }] }), empty);
  // Nothing of this content is of a kind OpenCode takes.
  assert.deepEqual(toolResult({ content: [{ type: "unknown" }] }), empty);
});

test("tool result text prefers output to content and serializes the whole fallback", () => {
  assert.deepEqual(toolResult({ content: [{ type: "text", text: "not shown" }], output: "é" }), { content: "é" });
  assert.deepEqual(toolResult({ extra: "x", result: "ok" }), { content: '{"extra":"x","result":"ok"}' });
  assert.deepEqual(toolResult({ extra: "x", result: [1e-6, 1.0] }), { content: '{"extra":"x","result":[0.000001,1]}' });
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
  const event = request({
    sessionID: "ses_1",
    tools: { board: {} },
    messages: [
      { role: "user", content: "go" },
      { role: "assistant", content: [{ type: "tool-call", id: "call_1" }] },
      { role: "tool", content: [{ type: "tool-result", id: "call_1", result }] },
    ],
  });
  await thalamus.context(ctx, event);
  assert.deepEqual((event.messages[2]!.content[0] as ToolResultPart).result, { type: "text", value: "file contents\n\nRemember to reduce." });
  assert.deepEqual(result, { type: "text", value: "file contents" }, "OpenCode's own result object is never changed");
  assert.equal(endpoint.calls.find((c) => c.path === "/oc2/surface")!.body.step, true);
});

test("OpenCode acknowledges the view only after the new surface renders successfully", async () => {
  const views: unknown[] = [];
  const reports: Record<string, unknown>[] = [];
  const ctx = context();
  const endpoint = module({
    "/oc2/surface": () => ({ ...plan, view_version: 4, ack_view: views.length === 0 }),
    "/oc2/step/rendered": (body: Record<string, unknown>) => {
      if (body.ack_view === true) {
        views.push(body.view_version);
        return { view_recorded: true };
      }
      reports.push(body);
      return {};
    },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  const event = (tools: object) => request({ sessionID: "ses_1", tools, messages: [] });
  await assert.rejects(thalamus.context(ctx, event({})), /thalamus_plan_tools_unregistered/);
  assert.deepEqual(views, []);
  const retry = event({ board: {} });
  await thalamus.context(ctx, retry);
  assert.ok(JSON.stringify(retry.system).includes(plan.system_text));
  assert.deepEqual(views, [4]);
  await thalamus.context(ctx, event({ board: {} }));
  assert.deepEqual(views, [4]);
  await new Promise((resolve) => setTimeout(resolve, 0));
  const ackUs = (reports[0].parts_us as Record<string, number>).view_ack;
  assert.ok(Number.isFinite(ackUs));
  assert.equal((reports[1].parts_us as Record<string, number> | undefined)?.view_ack, undefined);
  console.log(`OpenCode view acknowledgement: ${ackUs} µs (stand-in module)`);
});

test("an Anthropic request leaves out reasoning Anthropic didn't sign", async () => {
  // After a model switch OpenCode hands the earlier model's reasoning on without its
  // signature; it would go out as thinking with an empty signature.
  const ctx = context();
  ctx.rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", finish: "stop", content: [{ type: "reasoning", text: "thought" }, { type: "text", text: "done" }] },
    { id: "msg_u2", type: "user", text: "more" },
  ];
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  const messages = () => [
    { id: "msg_u", role: "user", content: [{ type: "text", text: "go" }] },
    { id: "msg_a", role: "assistant", content: [{ type: "reasoning", text: "thought" }, { type: "text", text: "done" }] },
    { id: "msg_u2", role: "user", content: [{ type: "text", text: "more" }] },
  ];
  const anthropic = request({ sessionID: "ses_1", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" }, messages: messages() });
  await thalamus.context(ctx, anthropic);
  assert.deepEqual(anthropic.messages[1]!.content, [{ type: "text", text: "done" }]);
  // Another provider's request is left as OpenCode built it.
  const other = request({ sessionID: "ses_2", tools: { board: {} }, model: { providerID: "openai", id: "gpt" }, messages: messages() });
  await thalamus.context(ctx, other);
  assert.deepEqual(other.messages[1]!.content, [{ type: "reasoning", text: "thought" }, { type: "text", text: "done" }]);
});

test("a request leaves out the messages a restart left behind, while the module lists them", async () => {
  // msg_a is the reply a stopped harness was writing, with a tool call, and msg_r the
  // prompt the module stored to resume the run.
  const ctx = context();
  ctx.rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", content: [{ type: "text", text: "half" }, { type: "tool", id: "call_1", name: "board", state: { status: "error", input: {}, content: [] } }] },
    { id: "msg_r", type: "user", text: "[Thalamus resumes the interrupted turn]" },
  ];
  let listed = ["msg_a", "msg_r"];
  const endpoint = module({ "/oc2/surface": () => ({ ...plan, excluded_message_ids: listed }) });
  const thalamus = createThalamus({ call: endpoint.call });
  const messages = () => [
    { id: "msg_u", role: "user", content: [{ type: "text", text: "go" }] },
    { id: "msg_a", role: "assistant", content: [{ type: "text", text: "half" }, { type: "tool-call", id: "call_1", name: "board", input: {} }] },
    { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "board", result: { type: "text", value: "cut" } }] },
    { id: "msg_r", role: "user", content: [{ type: "text", text: "[Thalamus resumes the interrupted turn]" }] },
  ];
  const resumed = request({ sessionID: "ses_1", tools: { board: {} }, messages: messages() });
  await thalamus.context(ctx, resumed);
  assert.deepEqual(resumed.messages.map((message) => message.id ?? message.role), ["msg_u"]);
  // Known before the next request asks, the list is applied before anything else.
  ctx.rows.push({ id: "msg_steer", type: "user", text: "steer" });
  const next = request({ sessionID: "ses_1", tools: { board: {} }, messages: [...messages(),
    { id: "msg_steer", role: "user", content: [{ type: "text", text: "steer" }] }] });
  await thalamus.context(ctx, next);
  assert.deepEqual(next.messages.map((message) => message.id ?? message.role), ["msg_u", "msg_steer"]);
  const step = endpoint.calls.filter((call) => call.path === "/oc2/surface").at(-1)?.body;
  assert.equal(step?.newest, "msg_steer");
  assert.deepEqual(step?.restart_triggers, ["msg_r"]);
  // A request that can be joined to the last one says how many of them it knows, so that the
  // module can tell a new one.
  await new Promise((resolve) => setTimeout(resolve, 0));
  ctx.rows.push({ id: "msg_more", type: "user", text: "more" });
  await thalamus.context(ctx, request({ sessionID: "ses_1", tools: { board: {} }, messages: [...messages(),
    { id: "msg_steer", role: "user", content: [{ type: "text", text: "steer" }] },
    { id: "msg_more", role: "user", content: [{ type: "text", text: "more" }] }] }));
  const joined = endpoint.calls.filter((call) => call.path === "/oc2/surface").at(-1)?.body.held;
  assert.equal((joined as Held | undefined)?.left_out, 2);
  // Once the module lists none, the session's requests carry every message again.
  listed = [];
  const later = request({ sessionID: "ses_1", tools: { board: {} }, messages: messages() });
  await thalamus.context(ctx, later);
  assert.deepEqual(later.messages.map((message) => message.id ?? message.role), ["msg_u", "msg_a", "tool", "msg_r"]);
});

test("a request leaves out the signed reasoning its signed floor's drop names", async () => {
  const ctx = context();
  ctx.rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", finish: "stop", content: [{ type: "reasoning", text: "thought" }, { type: "text", text: "done" }] },
    { id: "msg_u2", type: "user", text: "more" },
  ];
  // A session with no compaction plan whose tools changed: its rides-only plan names the
  // reasoning item (position 0 of `msg_a`) the floor retired, and carries no ride.
  const surface = { ...plan, ride_plan: { items: [], drop: { msg_a: ["0"] } } };
  const thalamus = createThalamus({ call: module({ "/oc2/surface": surface }).call });
  const reasoning = { type: "reasoning", text: "thought", providerMetadata: { anthropic: { signature: "SIG" } } };
  const event = request({
    sessionID: "ses_1",
    tools: { board: {} },
    messages: [
      { id: "msg_u", role: "user", content: [{ type: "text", text: "go" }] },
      { id: "msg_a", role: "assistant", content: [reasoning, { type: "text", text: "done" }] },
      { id: "msg_u2", role: "user", content: [{ type: "text", text: "more" }] },
    ],
  });
  await thalamus.context(ctx, event);
  assert.deepEqual(event.messages[1]!.content, [{ type: "text", text: "done" }]);
  assert.equal(event.messages.length, 3);
  assert.equal(JSON.stringify(event.messages).includes("SIG"), false);
});

test("a request names the newest stored message it carries", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/step/rendered": {} });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} }, messages: [
    { id: "msg_u1", role: "user", content: "go" },
    { id: "msg_a1", role: "assistant", content: [{ type: "tool-call", id: "call_1" }] },
    // A tool result and an instruction update carry no id of their own.
    { role: "tool", content: [{ type: "tool-result", id: "call_1", result: { type: "text", value: "done" } }] },
    { role: "system", content: [{ type: "text", text: "Updated instructions." }] },
  ] }));
  // A request carrying no stored message names none.
  await thalamus.context(context(), request({ sessionID: "ses_1", tools: { board: {} }, messages: [] }));
  await thalamus.prompt(context(), delivered());
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/surface").map((c) => c.body.newest),
    ["msg_a1", undefined, undefined]);
});

test("a request names its model, and the module's turn notes reach the routing accessor", async () => {
  installRouting(fake<ModuleCall>(async () => ({})));
  const notes = [{ after_tool_use_id: "toolu_1", text: "Reduce your context." }];
  let answer: unknown = { ...plan, turn_notes: notes };
  const endpoint = module({ "/oc2/surface": () => answer });
  const thalamus = createThalamus({ call: endpoint.call });
  const fields = { sessionID: "ses_notes", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
    messages: [{ role: "user", content: "go" }] };
  const event = request(fields);
  await thalamus.context(context(), event);
  assert.equal(endpoint.calls.find((c) => c.path === "/oc2/surface")!.body.model, "claude-opus-5-5");
  const accessor = (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
  const handle = accessor("ses_notes")!;
  assert.deepEqual(handle.turn_notes(), notes);
  assert.equal(event.messages.length, 1, "a note is never a message the plugin adds");
  // The next request's answer lists the session's notes afresh: none, here.
  answer = plan;
  await thalamus.context(context(), request({ ...event, tools: { board: {} } }));
  assert.deepEqual(handle.turn_notes(), []);
});

test("a prompt's admission hands the auth plugin its run's cache policy before the run's first request", async () => {
  const ctx = context();
  const policy = { ttl: "short", keep_warm: "off" };
  let answer: unknown = { ...plan, cache: { ttl: "long", keep_warm: "auto" } };
  const endpoint = module({ "/oc2/surface": () => answer });
  const thalamus = createThalamus({ call: endpoint.call });
  const accessor = (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
  const handle = accessor("ses_run_cache")!;
  const fields = { sessionID: "ses_run_cache", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
    messages: [{ role: "user", content: "go" }] };
  await thalamus.context(ctx, request(fields));
  assert.deepEqual(handle.cache(), { ttl: "long", keep_warm: "auto" });
  // The next run's plan changed only its policy: the prompt's admission lists it.
  answer = { ...plan, cache: policy };
  await thalamus.prompt(ctx, prompted({ sessionID: "ses_run_cache", prompt: { text: "next" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  assert.deepEqual(handle.cache(), policy);
  // An admission answer listing none (an older module) leaves what the session had.
  answer = { ...plan };
  await thalamus.prompt(ctx, prompted({ sessionID: "ses_run_cache", prompt: { text: "again" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  assert.deepEqual(handle.cache(), policy);
});

test("a steer keeps the account's chosen tier, a new turn clears it", async () => {
  const { rememberChosenTier, tierFrame } = await import("../service-tier.ts");
  const sessionID = "ses_speed_prompt";
  const ctx = context();
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  const frame = () => ({ sessionID, kind: "primary", model: { providerID: "openai", id: "gpt-5.5" }, frame: '{"type":"response.create"}' }) as Parameters<typeof tierFrame>[0];
  rememberChosenTier(sessionID, "gpt-5.5", "fast");
  await thalamus.prompt(ctx, prompted({ sessionID, prompt: { text: "steer" }, metadata: { [DELIVERY_KEY]: { mode: "steer" } } }));
  const joined = frame();
  tierFrame(joined);
  assert.equal(JSON.parse(joined.frame).service_tier, "priority");
  await thalamus.prompt(ctx, prompted({ sessionID, prompt: { text: "new" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  const fresh = frame();
  tierFrame(fresh);
  assert.equal(fresh.frame, '{"type":"response.create"}');
});

test("a request's cache policy reaches the routing accessor, and a plan tool call running in the module is a tool wait", async () => {
  const ctx = context();
  const policy = { ttl: "long", keep_warm: "auto" };
  let answer: unknown = { ...plan, cache: policy };
  let settle: (value: unknown) => void = () => {};
  const settled = new Promise((resolve) => { settle = resolve; });
  const endpoint = module({
    "/oc2/surface": () => answer,
    "/oc2/tools/execute": { pending: true },
    "/oc2/tools/wait": () => settled,
  });
  const thalamus = createThalamus({ call: endpoint.call });
  const accessor = (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
  const handle = accessor("ses_cache")!;
  const fields = { sessionID: "ses_cache", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
    messages: [{ role: "user", content: "go" }] };
  await thalamus.context(ctx, request(fields));
  assert.deepEqual(handle.cache(), policy);
  // A later answer listing none leaves the auth plugin its own settings.
  answer = { ...plan, cache: null };
  await thalamus.context(ctx, request(fields));
  assert.equal(handle.cache(), null);

  await thalamus.prompt(ctx, prompted({ sessionID: "ses_cache", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  const board = ctx.registered.get(registryKey("board"))!;
  assert.equal(handle.tool_wait(), null);
  const before = Date.now();
  const running = board.execute({ path: "a" }, { sessionID: "ses_cache", id: "call_1", messageID: "msg_1" });
  await new Promise((resolve) => setTimeout(resolve, 5));
  const wait = handle.tool_wait();
  assert.ok(wait && wait.since >= before && wait.since <= Date.now(), JSON.stringify(wait));
  settle({ result: { outcome: "completed", result: { content: [{ type: "text", text: "done" }] } } });
  await running;
  assert.equal(handle.tool_wait(), null, "an answered call is no longer waited on");
});

test("plan notes follow the user message that started their run, on every request, and a lost anchor is reported", async () => {
  const notes = [
    { after: "msg_u1", texts: ["The persona now answers in French.", 'Tool "board" is no longer available. Do not call it.'] },
    { after: "msg_gone", texts: ["An older note whose message a view dropped."] },
  ];
  const endpoint = module({ "/oc2/surface": { ...plan, plan_notes: notes }, "/oc2/step/rendered": {} });
  const thalamus = createThalamus({ call: endpoint.call });
  const fields = { sessionID: "ses_plan_notes", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
    messages: [{ role: "user", id: "msg_u1", content: "go" }, { role: "assistant", content: "done" }, { role: "user", id: "msg_u2", content: "again" }] };
  const rendered = async () => {
    const event = request(structuredClone(fields));
    await thalamus.context(context(), event);
    return event.messages.map((message) => [message.role, JSON.stringify(message.content)]);
  };
  const first = await rendered();
  assert.deepEqual(first, [
    ["user", '"go"'],
    ["system", JSON.stringify([{ type: "text", text: "The persona now answers in French." }])],
    ["system", JSON.stringify([{ type: "text", text: 'Tool "board" is no longer available. Do not call it.' }])],
    ["assistant", '"done"'],
    ["user", '"again"'],
  ]);
  // The same answer renders the same bytes on the next request: nothing is stored.
  assert.deepEqual(await rendered(), first);
  const surface = endpoint.calls.find((c) => c.path === "/oc2/surface")!.body;
  assert.equal(surface.provider, "anthropic");
  assert.equal(surface.model, "claude-opus-5-5");
  await new Promise((resolve) => setTimeout(resolve, 0));
  const report = endpoint.calls.find((c) => c.path === "/oc2/step/rendered")!.body;
  assert.deepEqual(report.plan_notes_missing, ["msg_gone"]);
});

test("OpenCode sends the program-move note and refusal verbatim", async () => {
  const ctx = context();
  const moved = 'Tool "board" is now available only inside code programs. Call it as tools.board from codemode, not directly.';
  const plain = 'Tool "old" is no longer available. Do not call it.';
  const notes = [{ after: "msg_u1", texts: [plain] }];
  const endpoint = module({
    "/oc2/surface": () => ({ ...plan, plan_notes: notes }),
    "/oc2/tools/execute": { accepted: false, reason: moved },
    "/oc2/step/rendered": {},
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.prompt(ctx, delivered("ses_1"));
  const render = async () => {
    const event = request({ sessionID: "ses_1", tools: { board: {} }, model: { providerID: "anthropic", id: "claude-opus-5-5" },
      messages: [{ role: "user", id: "msg_u1", content: "first" }, { role: "user", id: "msg_u2", content: "second" }] });
    await thalamus.context(ctx, event);
    return event.messages.filter((message) => message.role === "system").map((message) => JSON.stringify(message.content));
  };
  const before = await render();
  assert.deepEqual(before, [JSON.stringify([{ type: "text", text: plain }])]);
  notes.push({ after: "msg_u2", texts: [moved] });
  assert.deepEqual(await render(), [...before, JSON.stringify([{ type: "text", text: moved }])]);

  const board = ctx.registered.get(registryKey("board"))!;
  await assert.rejects(board.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_a" }), { message: moved });
});

test("each rendered request reports its timing once, after the hook returns and without waiting on the report", async () => {
  let clock = 1_000;
  const endpoint = module({
    // The module's answer takes 30 ms, a wait on the compaction provider included.
    "/oc2/surface": (body: Record<string, unknown>) => { if (body.step) clock += 30; return { ...plan, view_version: 4 }; },
    // A report the module never answers.
    "/oc2/step/rendered": () => new Promise(() => {}),
    "/oc2/step/refused": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, now: () => clock, clean: async () => (text: string) => text });
  const event = request({ sessionID: "ses_1", tools: { board: {} }, messages: [{ role: "user", content: "hi" }, { role: "assistant", content: "yes" }] });
  await thalamus.context(context(), event);
  const reports = () => endpoint.calls.filter((c) => c.path === "/oc2/step/rendered").map((c) => c.body);
  assert.deepEqual(reports(), [], "the report goes out after the hook has returned");
  await new Promise((resolve) => setTimeout(resolve, 0));
  const [{ parts_us, joined, asked, ...report }, ...more] = reports();
  assert.deepEqual(more, []);
  // The session's first request has no earlier one to be joined from, and the module
  // has said nothing yet about which requests must ask it.
  assert.deepEqual(joined, { not: "nothing_kept" });
  assert.deepEqual(asked, { must: "no_facts", bytes: 0 });
  assert.deepEqual(report, { session_id: "ses_1", elapsed_ms: 30, wait_ms: 30, entries: 2, view_version: 4, cached: false });
  // Where the render's time went: each part the render did, in whole microseconds, in
  // the order it did them. A request without a compaction view reads no rows and
  // renders from no plan, so it reports only the parts every request has.
  const parts = parts_us as Record<string, number>;
  const every = ["head", "rides", "notes", "tools"];
  const viewed = ["media", "rows", "numbers", "below", "plan"];
  assert.deepEqual(Object.keys(parts).filter((name) => !viewed.includes(name)), every);
  for (const [name, micros] of Object.entries(parts)) assert.ok(Number.isSafeInteger(micros) && micros >= 0, name);
  // A request the plugin refuses isn't a rendered request: it reports no timing.
  await assert.rejects(thalamus.context(context(), request({ sessionID: "ses_1", tools: {} })));
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(reports().length, 1);
});

// A session whose newest compaction marker is `msg_mk`: OpenCode builds its requests from
// the marker on, and the view keeps `msg_a` below it, a step whose tool call failed.
// `msg_a` as OpenCode's HTTP API serves it, in OpenCode's own key order, which isn't
// alphabetical: a row decoded and encoded again in another order would change the bytes
// of the message rebuilt from it.
const failedRowText = '{"id":"msg_a","type":"assistant","model":{"providerID":"probe","id":"probe"},'
  + '"content":[{"type":"tool","id":"call_1","name":"write","executed":false,"state":{"status":"error",'
  + '"input":{"path":"a","content":"b"},"error":{"type":"unknown","message":"denied"},"content":[]}}]}';
const afterMarker = () => {
  const ctx = context();
  ctx.rows = [
    { id: "msg_mk", type: "compaction", summary: "What came before." },
    { id: "msg_u2", type: "user", text: "Next turn." },
  ];
  return ctx;
};
const markerRequest = () => request({
  sessionID: "ses_mk",
  tools: { board: {} },
  model: { providerID: "probe", id: "probe" },
  messages: [
    { id: "msg_mk", role: "user", content: [{ type: "text", text: "What came before." }] },
    { id: "msg_u2", role: "user", content: [{ type: "text", text: "Next turn." }] },
  ],
});
// A plan keeping `msg_a` and numbering its failed call 5.
const markerPlan = { items: [{ item: "entry", mid: "msg_a", parts: [{ id: "0", prefix: true, tag: 5 }] }], drop: {}, through: "msg_a", last_tag: 5 };

test("rows kept below a compaction marker are rebuilt from OpenCode's own JSON text, and a request reports when it reused them", async () => {
  const endpoint = module({
    "/oc2/surface": { ...plan, plan: markerPlan, view_version: 1 },
    "/oc2/rows": { row_texts: [failedRowText] },
    "/oc2/step/rendered": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const first = markerRequest();
  await thalamus.context(afterMarker(), first);
  const sent = JSON.stringify(first.messages);
  // The failed call and its result rebuilt with OpenCode's own key order.
  assert.ok(sent.includes('"input":{"path":"a","content":"b"}'), sent);
  assert.ok(sent.includes('"value":{"error":{"type":"unknown","message":"denied"},"content":[]}'), sent);
  const second = markerRequest();
  await thalamus.context(afterMarker(), second);
  assert.equal(JSON.stringify(second.messages), sent, "the next request carries the same bytes");
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/rows").length, 1, "the rows are asked for once per marker");
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/rendered").map((c) => c.body.cached), [false, true]);
  // A module that answers rows in any other form refuses the request.
  const old = createThalamus({ call: module({ "/oc2/surface": { ...plan, plan: markerPlan }, "/oc2/rows": { rows: [JSON.parse(failedRowText)] },
    "/oc2/step/refused": {} }).call, clean: async () => (text: string) => text });
  await assert.rejects(old.context(afterMarker(), markerRequest()), { code: "thalamus_rows_unavailable" });
});

// A version taking over from another at a loader switch takes the questions the older
// one was answering in fork sessions: the fork's next model request still names its run.
test("a newer instance that adopts an older one's fork questions asks for the fork's run", async () => {
  const endpoint = module({ "/oc2/surface": plan, "/oc2/step/refused": {} });
  const older = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const ctx = context();
  await older.prompt(ctx, prompted({ sessionID: "ses_fork", messageID: "msg_q", prompt: { text: "Question?" },
    metadata: { [DELIVERY_KEY]: { run_id: "fork-run-1" } } }));
  const newer = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  newer.adoptForks(older.forks());
  const asked = endpoint.calls.length;
  await newer.context(ctx, request({
    sessionID: "ses_fork",
    messages: [{ id: "msg_q", role: "user", content: [{ type: "text", text: "Question?" }] }],
  })).catch(() => {});
  const surface = endpoint.calls.slice(asked).find((c) => c.path === "/oc2/surface");
  assert.equal(surface?.body.run_id, "fork-run-1", JSON.stringify(endpoint.calls.slice(asked)));
});

// The rows kept below markers are kept for the sessions that rendered most lately only:
// the oldest is dropped past the bound and reads its rows again at its next request.
test("rows kept below markers are kept only for the sessions that rendered most lately", async () => {
  const endpoint = module({
    "/oc2/surface": { ...plan, plan: markerPlan, view_version: 1 },
    "/oc2/rows": { row_texts: [failedRowText] },
    "/oc2/step/rendered": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const render = (session: string) => thalamus.context(afterMarker(), request({
    sessionID: session,
    tools: { board: {} },
    model: { providerID: "probe", id: "probe" },
    messages: [
      { id: "msg_mk", role: "user", content: [{ type: "text", text: "What came before." }] },
      { id: "msg_u2", role: "user", content: [{ type: "text", text: "Next turn." }] },
    ],
  }));
  const reads = () => endpoint.calls.filter((c) => c.path === "/oc2/rows").length;
  for (let i = 0; i <= 64; i++) await render(`ses_k${i}`);
  assert.equal(reads(), 65);
  await render("ses_k64");
  assert.equal(reads(), 65, "a session among the latest read its rows again");
  await render("ses_k0");
  assert.equal(reads(), 66, "the oldest session kept its rows past the bound");
});

// A view keeps the session's history from its cut, the oldest message it keeps, and the
// module answers only the rows from that cut up to the marker. A later view under the
// same marker may cut earlier and keep a row the first answer left out.
test("rows kept below a marker are read again when a new view applies under the same marker", async () => {
  const keptRowText = '{"id":"msg_k","type":"user","text":"Kept by the wider view."}';
  const widerPlan = {
    items: [{ item: "entry", mid: "msg_k", parts: [{ id: "0", prefix: true, tag: 4 }] }, ...markerPlan.items],
    drop: {}, through: "msg_a", last_tag: 5,
  };
  const endpoint = module({
    "/oc2/surface": { ...plan, plan: markerPlan, view_version: 1 },
    "/oc2/rows": { row_texts: [failedRowText] },
    "/oc2/step/rendered": {},
  });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  await thalamus.context(afterMarker(), markerRequest());
  endpoint.routes["/oc2/surface"] = { ...plan, plan: widerPlan, view_version: 2 };
  endpoint.routes["/oc2/rows"] = { row_texts: [keptRowText, failedRowText] };
  const second = markerRequest();
  await thalamus.context(afterMarker(), second);
  assert.ok(JSON.stringify(second.messages).includes("Kept by the wider view."), JSON.stringify(second.messages));
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/rows").length, 2, "the new view read its rows");
});

// A large session's rows come a page at a time; the request is the same as from one
// answer. A page refused as `rows_changed` (the view moved between pages) reads them
// again from the first.
test("rows kept below a marker read in pages build the same request as one answer", async () => {
  const keptRowText = '{"id":"msg_k","type":"user","text":"Kept by the wider view."}';
  const widerPlan = {
    items: [{ item: "entry", mid: "msg_k", parts: [{ id: "0", prefix: true, tag: 4 }] }, ...markerPlan.items],
    drop: {}, through: "msg_a", last_tag: 5,
  };
  const render = async (rows: unknown) => {
    const endpoint = module({ "/oc2/surface": { ...plan, plan: widerPlan, view_version: 1 }, "/oc2/rows": rows, "/oc2/step/rendered": {}, "/oc2/step/refused": {} });
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const request = markerRequest();
    await thalamus.context(afterMarker(), request);
    return { sent: JSON.stringify(request.messages), pages: endpoint.calls.filter((c) => c.path === "/oc2/rows").map((c) => c.body.page) };
  };
  const whole = await render({ row_texts: [keptRowText, failedRowText] });
  const paged = await render((body: { page: { from: number; set?: string } }) => body.page.from === 0
    ? { row_texts: [keptRowText], set: "s1", next: 1 }
    : { row_texts: [failedRowText], set: "s1" });
  assert.equal(paged.sent, whole.sent);
  assert.deepEqual(paged.pages, [{ from: 0 }, { from: 1, set: "s1" }]);
  let moved = false;
  const again = await render((body: { page: { from: number; set?: string } }) => {
    if (body.page.from === 0) return { row_texts: [keptRowText], set: moved ? "s2" : "s1", next: 1 };
    if (body.page.set === "s1") {
      moved = true;
      return { refused: "rows_changed" };
    }
    return { row_texts: [failedRowText], set: "s2" };
  });
  assert.equal(again.sent, whole.sent);
  assert.deepEqual(again.pages, [{ from: 0 }, { from: 1, set: "s1" }, { from: 0 }, { from: 1, set: "s2" }]);
  // A module that can't read them at this moment is asked twice more.
  let busy = 2;
  const later = await render(() => busy-- > 0
    ? { accepted: false, reason: "shim_unavailable" }
    : { row_texts: [keptRowText, failedRowText] });
  assert.equal(later.sent, whole.sent);
  assert.equal(later.pages.length, 3);
  await assert.rejects(render({ accepted: false, reason: "shim_unavailable" }), { code: "thalamus_rows_unavailable" });
  // A page that doesn't move on refuses the request.
  await assert.rejects(render({ row_texts: [], set: "s1", next: 0 }), { code: "thalamus_rows_unavailable" });
});

test("a request reports whether counting on gives its parts the plan's numbers, and a difference once", async () => {
  // A reply that failed while reasoning: OpenCode sends its reasoning as plain text. The
  // module knows the item as reasoning, which takes no number; counted from the request
  // alone it is a text, which does.
  const rows = [
    { id: "msg_u", type: "user", text: "hi" },
    { id: "msg_a", type: "assistant", error: { type: "aborted" }, content: [{ type: "reasoning", text: "thinking" }, { type: "text", text: "ok" }] },
    { id: "msg_v", type: "user", text: "again" },
  ];
  const items = [
    { item: "entry", mid: "msg_u", parts: [{ id: "text", prefix: true, tag: 7 }] },
    { item: "entry", mid: "msg_a", parts: [{ id: "0" }, { id: "1", prefix: true, tag: 8 }] },
    { item: "entry", mid: "msg_v", parts: [{ id: "text", prefix: true, tag: 9 }] },
  ];
  const messages = [
    { id: "msg_u", role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [{ type: "text", text: "thinking" }, { type: "text", text: "ok" }] },
    { id: "msg_v", role: "user", content: [{ type: "text", text: "again" }] },
  ];
  // What a request of the session's first `count` rows reports about its numbers.
  const endpoint = module({ "/oc2/surface": {}, "/oc2/step/rendered": {} });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const numbersOf = async (count: number) => {
    const ctx = context();
    ctx.rows = rows.slice(0, count);
    endpoint.routes["/oc2/surface"] = { ...plan, view_version: 1, plan: { items: items.slice(0, count), drop: {}, through: rows[count - 1]!.id, last_tag: 9 } };
    const event = request({ sessionID: "ses_n", tools: { board: {} }, model: { providerID: "probe", id: "probe" }, messages: messages.slice(0, count) });
    await thalamus.context(ctx, event);
    await new Promise((resolve) => setTimeout(resolve, 0));
    return { numbers: endpoint.calls.filter((c) => c.path === "/oc2/step/rendered").at(-1)!.body.numbers, sent: JSON.stringify(event.messages) };
  };
  assert.deepEqual((await numbersOf(1)).numbers, { compared: 1 });
  const differing = await numbersOf(2);
  assert.deepEqual(differing.numbers, { compared: 2, differ: { mid: "msg_a", part: 0, kind: "text", module: null, counted: 8 } });
  // The request itself is rendered from the plan, whatever the count says.
  assert.ok(differing.sent.includes('"text":"thinking"') && differing.sent.includes("\u00a78\u00a7 ok"), differing.sent);
  // The message stays in the request: its difference isn't reported a second time.
  assert.deepEqual((await numbersOf(3)).numbers, { compared: 2 });
  // Once the request is rid of it, a later difference is reported again.
  assert.deepEqual((await numbersOf(1)).numbers, { compared: 1 });
  assert.deepEqual((await numbersOf(2)).numbers, { compared: 2, differ: { mid: "msg_a", part: 0, kind: "text", module: null, counted: 8 } });
});

test("a request renders by its view's render epoch, and by the earliest without one", async () => {
  const failed = async (surface: object) => {
    const endpoint = module({ "/oc2/surface": { ...plan, plan: markerPlan, ...surface }, "/oc2/rows": { row_texts: [failedRowText] },
      "/oc2/step/rendered": {} });
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const event = markerRequest();
    await thalamus.context(afterMarker(), event);
    return (event.messages[1]!.content[0] as ToolResultPart).result;
  };
  assert.deepEqual(await failed({ render_epoch: 2 }),
    { type: "error", value: '\u00a75\u00a7 {"error":{"type":"unknown","message":"denied"},"content":[]}' });
  const unnumbered = { type: "error", value: { error: { type: "unknown", message: "denied" }, content: [] } };
  assert.deepEqual(await failed({ render_epoch: 1 }), unnumbered);
  assert.deepEqual(await failed({}), unnumbered);
});

// OpenCode's own notes (here a new day's date note, from its `system` row msg_s) go out
// under a view first served before the host-notes epoch, and never after it, nor in a
// session without a compaction plan.
test("OpenCode's own notes go out only under a view served before the host-notes epoch", async () => {
  const note = { role: "system", content: [{ type: "text", text: "Today's date is now: Sat Dec 05 2026" }] };
  const effort = { role: "system", content: [{ type: "effort", effort: "high", previous: "low" }] };
  const rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_s", type: "system", text: "Today's date is now: Sat Dec 05 2026" },
    { id: "msg_m", type: "model-switched" },
    { id: "msg_u2", type: "user", text: "more" },
  ];
  const viewPlan = { items: [
    { item: "entry", mid: "msg_u", parts: [{ id: "text", prefix: true, tag: 1 }] },
    { item: "entry", mid: "msg_s", parts: [{ id: "text" }] },
    { item: "entry", mid: "msg_u2", parts: [{ id: "text", prefix: true, tag: 2 }] },
  ], drop: {}, through: "msg_u2", last_tag: 2 };
  const sent = async (surface: object) => {
    const endpoint = module({ "/oc2/surface": { ...plan, ...surface }, "/oc2/step/rendered": {} });
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const ctx = context();
    ctx.rows = rows;
    const event = request({ sessionID: "ses_notes", tools: { board: {} }, messages: [
      { id: "msg_u", role: "user", content: [{ type: "text", text: "go" }] },
      note,
      effort,
      { id: "msg_u2", role: "user", content: [{ type: "text", text: "more" }] },
    ] });
    await thalamus.context(ctx, event);
    return event.messages.map((message) => message.id ?? (message.content as { type: string }[])[0]!.type);
  };
  assert.deepEqual(await sent({ plan: viewPlan, view_version: 3, render_epoch: 5 }), ["msg_u", "text", "effort", "msg_u2"]);
  assert.deepEqual(await sent({ plan: viewPlan, view_version: 3, render_epoch: 6 }), ["msg_u", "effort", "msg_u2"]);
  assert.deepEqual(await sent({}), ["msg_u", "effort", "msg_u2"]);
});

test("a view edit the request can't render is reported, and the request is rendered again under the plan the module then serves", async () => {
  const rows = [{ id: "msg_u", type: "user", text: "hi" }];
  const messages = [{ id: "msg_u", role: "user", content: [{ type: "text", text: "hi" }] }];
  const planOf = (item: object) => ({ ...plan, view_version: 4, plan: { items: [item], drop: {}, through: "msg_u", last_tag: 1 } });
  const plain = { item: "entry", mid: "msg_u", parts: [{ id: "text", prefix: true, tag: 1 }] };
  // A replace of a field no part has: this host can't render it.
  const unrenderable = { item: "entry", mid: "msg_u", parts: [{ id: "text", prefix: true, tag: 1, replace: [{ field: "summary", value: "x" }] }] };
  // Renders one request whose first answer carries `first` and every later one the plain
  // plan, with the module answering the report with `retry`.
  const run = async (first: object, retry: boolean) => {
    const surfaces = [planOf(first)];
    const endpoint = module({
      "/oc2/surface": () => surfaces.shift() ?? planOf(plain),
      "/oc2/step/render_failed": { accepted: true, retry },
      "/oc2/step/refused": {},
      "/oc2/step/rendered": {},
    });
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const ctx = context();
    ctx.rows = rows;
    const event = request({ sessionID: "ses_f", tools: { board: {} }, model: { providerID: "probe", id: "probe" }, messages });
    const outcome = await thalamus.context(ctx, event).then(() => "sent", (error: { code?: string }) => error.code);
    const paths = (path: string) => endpoint.calls.filter((c) => c.path === path);
    return { outcome, paths, sent: JSON.stringify(event.messages) };
  };
  const again = await run(unrenderable, true);
  assert.equal(again.outcome, "sent");
  assert.deepEqual(again.paths("/oc2/step/render_failed").map((c) => c.body),
    [{ session_id: "ses_f", view_version: 4, edit: { mid: "msg_u", part: "text", field: "summary" } }]);
  assert.equal(again.paths("/oc2/surface").length, 2);
  assert.ok(again.sent.includes("\u00a71\u00a7 hi"), again.sent);
  assert.equal(again.paths("/oc2/step/refused").length, 0);
  // A module that serves the view as before leaves the request refused, as it always was.
  const kept = await run(unrenderable, false);
  assert.equal(kept.outcome, "plan_stale");
  assert.equal(kept.paths("/oc2/surface").length, 1);
  assert.equal(kept.paths("/oc2/step/refused").length, 1);
  // A message the request didn't load is no edit's fault: nothing is reported.
  const untraced = await run({ ...plain, mid: "msg_gone" }, true);
  assert.equal(untraced.outcome, "plan_stale");
  assert.equal(untraced.paths("/oc2/step/render_failed").length, 0);
  assert.equal(untraced.paths("/oc2/step/refused").length, 1);
});


test("a provider route closing mid-call tells the model to check before repeating", async () => {
  const ctx = context();
  const endpoint = module({
    "/oc2/surface": plan,
    "/oc2/tools/execute": { result: { outcome: "outcome_unknown", code: "provider_route_closed" } },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.prompt(ctx, prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  const board = ctx.registered.get(registryKey("board"))!;
  await assert.rejects(board.execute({ path: "a" }, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" }), {
    message: "The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it.",
    code: "provider_route_closed",
    outcome: "outcome_unknown",
  });
});

const toolOutcomeUnknown = "this call may have run; check its effects before repeating it";

test("delivered tool errors reject with the model-visible text", async () => {
  const ctx = context();
  const content = [
    { type: "text", text: "Approval needed 🪄" },
    { type: "image", mimeType: "image/png", data: "dGVzdA==" },
    { type: "text", text: "Try again after approval." },
  ];
  let result: unknown;
  const thalamus = createThalamus({ call: async (route) => route === "/oc2/surface" ? plan :
    { result: { outcome: "completed", result } } });
  await thalamus.prompt(ctx, delivered("ses_1"));
  await thalamus.hydrate(ctx, [{ session_id: "ses_fork", tools: plan.tools, allowed: ["board"] }]);
  thalamus.adoptForks([["ses_fork", { run_id: "run_fork", question: "msg_q", step: 1 }]]);
  const board = ctx.registered.get(registryKey("board"))!;
  for (const sessionID of ["ses_1", "ses_fork"]) {
    const execute = () => board.execute({ path: "a" }, { sessionID, id: "call_1", messageID: "msg_1" });
    result = { content, isError: false };
    assert.deepEqual(await execute(), { content: [content[0],
      { type: "file", mime: "image/png", uri: "data:image/png;base64,dGVzdA==" }, content[2]] });
    for (const failure of [{ isError: true }, { error: { code: "spend_approval_pending" } }]) {
      result = { content, ...failure };
      await assert.rejects(execute(), { message: "Approval needed 🪄\nTry again after approval." });
    }
  }
});

for (const fault of ["outage", "undecodable reply"] as const) {
  test(`a keyed OpenCode tool returns an unknown result after an ${fault}`, async () => {
    const ctx = context();
    let clock = 0;
    const requests: { path: string; text: string }[] = [];
    const call = createClient({ url: "http://module.test", token: "token" }, async (url, init) => {
      const path = new URL(String(url)).pathname;
      if (path === "/oc2/surface") return Response.json(plan);
      requests.push({ path, text: String(init?.body) });
      if (fault === "outage") return new Response(null, { status: 503 });
      if (path === "/oc2/tools/execute") return Response.json({ pending: true });
      return new Response("{invalid");
    }, { outageMs: 25, retryMs: 10, now: () => clock, sleep: async (ms) => { clock += ms; } });
    const thalamus = createThalamus({ call, now: () => clock });
    await thalamus.prompt(ctx, delivered("ses_1"));
    const board = ctx.registered.get(registryKey("board"))!;
    const result = await board.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
    assert.deepEqual(result, { content: toolOutcomeUnknown });
    assert.ok(requests.every(({ text }) => JSON.parse(text).call_key === "msg_1/call_1"));
    if (fault === "outage") {
      assert.equal(clock, 25, "the adapter waited out the whole outage window");
      assert.deepEqual(requests.map(({ path }) => path), Array(3).fill("/oc2/tools/execute"));
      assert.equal(new Set(requests.map(({ text }) => text)).size, 1, "recovery only sent the same keyed request");
    } else {
      assert.deepEqual(requests.map(({ path }) => path), ["/oc2/tools/execute", "/oc2/tools/wait"]);
    }
  });
}

for (const reply of ["unknown outcome", "relay loss", "undecodable reply", "refusal", "failure before send"] as const) {
  test(`an OpenCode fork gives the model a tool result after ${reply}`, async () => {
    const ctx = context();
    const requests: Record<string, unknown>[] = [];
    const call = createClient({ url: "http://module.test", token: "token" }, async (url, init) => {
      assert.equal(new URL(String(url)).pathname, "/oc2/tools/execute");
      requests.push(JSON.parse(String(init?.body)));
      if (reply === "relay loss") throw new TypeError("connection reset");
      if (reply === "undecodable reply") return new Response("{invalid");
      if (reply === "refusal") return Response.json({ accepted: false, reason: "tool_not_selected" });
      return Response.json({ result: { outcome: "outcome_unknown", code: "provider_route_closed" } });
    });
    const thalamus = createThalamus({ call });
    await thalamus.hydrate(ctx, [{ session_id: "ses_fork", tools: plan.tools, allowed: ["board"] }]);
    thalamus.adoptForks([["ses_fork", { run_id: "run_fork", question: "msg_q", step: 1 }]]);
    const board = ctx.registered.get(registryKey("board"))!;
    const input = reply === "failure before send" ? { toJSON() { throw new SyntaxError("cannot encode tool arguments"); } } : { path: "a" };
    const result = await board.execute(input, { sessionID: "ses_fork", id: "call_1", messageID: "msg_1" });
    if (reply === "failure before send") {
      assert.deepEqual(result, { content: "This tool isn't available on a quick question." });
      assert.equal(requests.length, 0);
      return;
    }
    assert.deepEqual(result, { content: reply === "refusal" ? "This tool isn't available on a quick question." : toolOutcomeUnknown });
    assert.equal(requests.length, 1);
    const { request_id, ...relayed } = requests[0]!;
    assert.equal(typeof request_id, "string");
    assert.deepEqual(relayed, {
      session_id: "ses_fork", call_id: "call_1", message_id: "msg_1", tool: "board", args: { path: "a" },
      run_id: "run_fork", step: 1,
    });
  });
}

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
  await thalamus.prompt(ctx, prompted({ sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } }));
  const board = ctx.registered.get(registryKey("board"))!;
  const result = await board.execute({ path: "a" }, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
  assert.deepEqual(JSON.stringify(result).includes("consented"), true);
  const asked = endpoint.calls.filter((c) => c.path.startsWith("/oc2/tools/"));
  assert.deepEqual(asked.map((c) => c.path),
    ["/oc2/tools/execute", "/oc2/tools/wait", "/oc2/tools/wait", "/oc2/tools/wait"]);
  for (const c of asked) assert.equal(c.body.call_key, "msg_1/call_1");

  // A stop names the call by its key, which is how the module knows a running call.
  const signal = Object.assign(new EventTarget(), { aborted: false });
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

test("a module-cancelled OpenCode tool fails with an unknown-outcome message and keeps its metadata", async () => {
  const ctx = context();
  const outcome = { outcome: "cancelled", code: "host_replaced" };
  const endpoint = module({
    "/oc2/surface": plan,
    "/oc2/tools/execute": { pending: true },
    "/oc2/tools/wait": { result: outcome },
  });
  await createThalamus({ call: endpoint.call }).prompt(ctx, delivered());
  const board = ctx.registered.get(registryKey("board"))!;
  await assert.rejects(board.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" }), {
    ...outcome,
    message: "The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it.",
  });
});

test("a held call waits as long as its own session's plan allows, whichever session registered the tool last", async () => {
  const ctx = context();
  // Two sessions' plans offer `board` with different reply limits: an hour for the
  // first, a second for the other.
  const held = { ...plan, tools: [{ ...plan.tools[0]!, reply: { max_ms: 3_600_000 } }] };
  const quick = { ...plan, tools: [{ ...plan.tools[0]!, reply: { max_ms: 1_000 } }] };
  const surfaces: Record<string, unknown> = { ses_1: held, ses_2: quick };
  // How long each tool request may wait, by session.
  const waits: Record<string, number[]> = { ses_1: [], ses_2: [] };
  const answered = new Set<string>();
  const call = fake<ModuleCall>(async (path: string, body: Record<string, unknown>, ms?: number) => {
    const session = body.session_id as string;
    if (path === "/oc2/surface") return surfaces[session];
    if (path === "/oc2/tools/execute") return { pending: true };
    if (path === "/oc2/tools/wait") {
      waits[session]!.push(ms!);
      if (answered.has(session)) return { result: { outcome: "completed", result: "done" } };
      answered.add(session);
      return { pending: true };
    }
    return {};
  });
  const thalamus = createThalamus({ call });
  await thalamus.prompt(ctx, delivered("ses_1"));
  await thalamus.context(ctx, request({ sessionID: "ses_1", tools: { board: {} } }));
  // The other session's prompt registers its own definition of `board` over the first's.
  await thalamus.prompt(ctx, delivered("ses_2"));
  await thalamus.context(ctx, request({ sessionID: "ses_2", tools: { board: {} } }));
  const board = ctx.registered.get(registryKey("board"))!;
  await board.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
  await board.execute({}, { sessionID: "ses_2", id: "call_1", messageID: "msg_2" });
  // The held call asks with the full tool request wait, its hour being far off; the
  // quick one with what is left of its second and the reply margin.
  assert.deepEqual(waits.ses_1, [120_000, 120_000]);
  assert.ok(waits.ses_2!.length === 2 && waits.ses_2!.every((ms) => ms <= 31_000), JSON.stringify(waits.ses_2));
});

test("an undeclared call can outlast ten minutes but not the full day and reply margin", async () => {
  for (const elapsed of [660_000, 86_430_000]) {
    let clock = 0;
    const ctx = context();
    const endpoint = module({
      "/oc2/surface": { ...plan, tools: [{ ...plan.tools[0]!, reply: undefined }] },
      "/oc2/tools/execute": () => { clock += elapsed; return { pending: true }; },
      "/oc2/tools/wait": { result: { outcome: "completed", result: "done" } },
    });
    await createThalamus({ call: endpoint.call, now: () => clock }).prompt(ctx, delivered());
    const result = await ctx.registered.get(registryKey("board"))!.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
    assert.equal(endpoint.calls.some(c => c.path === "/oc2/tools/cancel"), elapsed === 86_430_000);
    if (elapsed === 660_000) assert.deepEqual(result, { content: "done" });
  }
});

test("a call that its provider holds outlasts the tool's own limit", async () => {
  const ctx = context();
  const quick = { ...plan, tools: [{ ...plan.tools[0]!, reply: { max_ms: 1_000 } }] };
  let clock = 0;
  let waits = 0;
  const endpoint = module({
    "/oc2/surface": quick,
    "/oc2/tools/execute": { pending: true },
    // An hour passes with each wait. Only the first answer says that the call is held.
    "/oc2/tools/wait": () => {
      waits += 1;
      if (waits === 1) return { pending: true, held: true };
      clock += 3_600_000;
      return waits < 5 ? { pending: true } : { result: { outcome: "completed", result: "approved" } };
    },
  });
  await createThalamus({ call: endpoint.call, now: () => clock }).prompt(ctx, delivered());
  const board = ctx.registered.get(registryKey("board"))!;
  const result = await board.execute({}, { sessionID: "ses_1", id: "call_1", messageID: "msg_1" });
  assert.deepEqual(result, { content: "approved" });
  assert.equal(waits, 5);
  assert.ok(!endpoint.calls.some((c) => c.path === "/oc2/tools/cancel"));
});

// Under the loader, a version takes over a folder's running sessions (`hydrate`): their
// plan tools are registered under the loader's permission action, so a call already in
// flight finds its tool, and the gate lets each session's own tools through.
test("hydrate registers the running sessions' tools under the loader's permission, and the gate admits them", async () => {
  const ctx = context();
  const thalamus = createThalamus({ call: module({}).call, toolPermission: "thalamus" });
  const board = plan.tools[0]!;
  await thalamus.hydrate(ctx, [
    { session_id: "ses_1", tools: [board], allowed: ["board"] },
    { session_id: "ses_2", tools: [board], allowed: [] },
  ]);
  assert.deepEqual(ctx.registered.get(registryKey("board"))!.options, { codemode: false, permission: "thalamus" });
  assert.equal(ctx.reloads, 1);
  thalamus.gate(fake({ sessionID: "ses_1", tool: "board" }));
  assert.throws(() => thalamus.gate(fake({ sessionID: "ses_2", tool: "board" })), { code: "tool_not_selected" });
  // Without the loader, tools register as before.
  const plain = context();
  const old = createThalamus({ call: module({}).call });
  await old.hydrate(plain, [{ session_id: "ses_1", tools: [board], allowed: ["board"] }]);
  assert.deepEqual(plain.registered.get(registryKey("board"))!.options, { codemode: false });
});

test("under the loader every module request names the loader and version, and every answer is shown to it", async () => {
  const sent: Record<string, string>[] = [];
  const seen: object[] = [];
  const fetchImpl = (async (_url: string, init: RequestInit) => {
    sent.push(init.headers as Record<string, string>);
    return new Response(JSON.stringify({ plugin: { version: "v2", entry: "/v/2" } }));
  }) as typeof fetch;
  const call = createClient({ url: "http://127.0.0.1:1", token: "t" }, fetchImpl, {
    headers: () => ({ "x-thalamus-loader": "l1", "x-thalamus-plugin": "v1", authorization: "Bearer forged" }),
    observe: (answer) => seen.push(answer),
  });
  await call("/oc2/surface", { session_id: "ses_1" });
  assert.equal(sent[0]!["x-thalamus-loader"], "l1");
  assert.equal(sent[0]!["x-thalamus-plugin"], "v1");
  // The loader's headers can't replace the link's own token.
  assert.equal(sent[0]!.authorization, "Bearer t");
  assert.deepEqual(seen, [{ plugin: { version: "v2", entry: "/v/2" } }]);
});

test("an already aborted tool is never posted to the module", async () => {
  const ctx = context();
  const endpoint = module({
    "/oc2/surface": plan,
    "/oc2/tools/execute": { result: { outcome: "completed", result: "ran" } },
  });
  await createThalamus({ call: endpoint.call }).prompt(ctx, delivered());
  const signal = AbortSignal.abort();
  const tool = ctx.registered.get(registryKey("board"))!;
  const outcome = await tool.execute({}, { sessionID: "ses_1", messageID: "msg_1", id: "aborted", signal }).catch((error) => error.code);
  assert.deepEqual(endpoint.calls.filter(({ path }) => path === "/oc2/tools/execute"), [], "posted an already aborted tool");
  assert.equal(outcome, "cancelled");
});

test("a tool aborted while waiting behind submit_result is never posted", async () => {
  const ctx = context();
  const reply = { result: { outcome: "completed", result: "ran" } };
  let answerSubmit!: (value: typeof reply) => void;
  const submitted = new Promise<typeof reply>((resolve) => { answerSubmit = resolve; });
  const endpoint = module({
    "/oc2/surface": { ...plan, tools: [...plan.tools, { ...plan.tools[0]!, name: "submit_result" }] },
    "/oc2/tools/execute": (body: Record<string, unknown>) => body.tool === "submit_result" ? submitted : reply,
    "/oc2/tools/cancel": { accepted: true },
  });
  await createThalamus({ call: endpoint.call }).prompt(ctx, delivered());
  const at = { sessionID: "ses_1", messageID: "msg_1" };
  const submit = ctx.registered.get(registryKey("submit_result"))!.execute({}, { ...at, id: "submit" });
  const abort = new AbortController();
  const waiting = ctx.registered.get(registryKey("board"))!.execute({}, { ...at, id: "waiting", signal: abort.signal }).catch((error) => error.code);
  abort.abort();
  answerSubmit(reply);
  await submit;
  const outcome = await waiting;
  assert.deepEqual(endpoint.calls.filter(({ path }) => path === "/oc2/tools/execute").map(({ body }) => body.tool), ["submit_result"], "posted a tool aborted before dispatch");
  assert.equal(outcome, "cancelled");
});

// Restart prompts are read from the trailing user messages only: steers may follow the
// prompt, but a prompt behind an assistant reply belongs to a step already taken.
test("restart prompts are read from the request's trailing user messages", () => {
  const prompt = "[Thalamus resumes the interrupted turn]";
  const msg = (id: string, role: string, content: unknown) => ({ id, role, content });
  const list = (...m: unknown[]) => m as Parameters<typeof restartTriggersOf>[0];
  assert.deepEqual(restartTriggersOf(list(msg("a", "assistant", []), msg("r", "user", prompt), msg("s", "user", "steer"))), ["r"]);
  assert.deepEqual(restartTriggersOf(list(msg("r", "user", [{ type: "text", text: prompt }]))), ["r"]);
  assert.deepEqual(restartTriggersOf(list(msg("r", "user", prompt), msg("a", "assistant", []))), []);
  assert.deepEqual(restartTriggersOf(undefined), []);
});
