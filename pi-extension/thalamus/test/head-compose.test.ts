import test from "node:test";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { registerManagedHead } from "../head/compose.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { PiHelpers } from "../head/step.ts";
import type { SessionEntry } from "../host.ts";
import type { ToolExecuteBody } from "../wire.ts";
import { TRUST_ENV, TRUST_ID_ENV } from "../head/catalog-trust.ts";
import { agentPi, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

const SESSION = "pi-session";

// A connector that records every module call. Watches wait until a reply is
// offered, the way the module holds an unchanged watch as a long poll.
function connector({ opened = {}, toolReply, eventsDelayMs = 0, surface }: {
  opened?: object;
  toolReply?: (payload: ToolExecuteBody) => unknown;
  eventsDelayMs?: number;
  // What the module answers at each run's start; without it that call fails.
  surface?: () => unknown;
} = {}) {
  // What the extension sent on each route, and the order its turn-end calls and controls
  // arrived in. `wrote` counts the turn ends it told the module of.
  const calls: { wrote: number; state: Observed[]; tool: Observed[]; events: Observed[]; preUser: Observed[]; order: string[] } =
    { wrote: 0, state: [], tool: [], events: [], preUser: [], order: [] };
  const waiters: ((reply: unknown) => void)[] = [];
  const replies: unknown[] = [];
  let closed = false;
  let watches = 0;
  return {
    calls, initial: { lineage: "line", first_ordinal: 0, seq: 0 },
    get closed() { return closed; },
    // How many watches the extension has made: a session's first comes once it is set up.
    get watches() { return watches; },
    offer(reply: unknown) {
      const waiter = waiters.shift();
      if (waiter) waiter(reply); else replies.push(reply);
    },
    connection: fake<HeadConnection>({
      open: async () => ({ lineage: "line", first_ordinal: 0, seq: 0, run_control: "rpc", ...opened }),
      tool: async (payload: ToolExecuteBody, deadline: number) => { calls.tool.push({ payload, deadline }); return toolReply!(payload); },
      cancelTool: async () => ({}),
      ...(surface ? { surface: async () => surface() } : {}),
      // Routing has no account to give; an auth plugin then keeps its own choice.
      routing: async () => ({ choice: null }),
      // A turn ended: the module reads Pi's journal itself, so the call names no entry.
      wrote: async (...sent: unknown[]) => {
        assert.deepEqual(sent, [], "a turn end hands the module no entry");
        calls.wrote++;
        calls.order.push("wrote");
        return {};
      },
      // A session whose plan names no compaction provider: no plan to render.
      step: async () => ({}),
      stepRefused: async () => ({}),
      // The module always answers here.
      available: async () => {},
      inOutage: () => false,
      outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
      outageMs: () => 0,
      marker: async () => ({}),
      reopen: async () => ({ lineage: "line", first_ordinal: 0, seq: 0 }),
      watch: () => {
        watches++;
        return replies.length ? Promise.resolve(replies.shift()) : new Promise((resolve) => waiters.push(resolve));
      },
      // A typed message through the session's pre-user hooks, which leave it as it is.
      preUser: async (payload: Observed) => { calls.preUser.push(payload); return { blocks: payload.blocks }; },
      // No longer called: whether Pi runs a turn is the module's to read over Pi's RPC
      // pipe. Kept so a report would show up here rather than as a missing method.
      state: async (payload: Observed) => { calls.state.push(payload.state); return {}; },
      events: async (payload: Observed) => {
        await new Promise((resolve) => setTimeout(resolve, eventsDelayMs));
        calls.events.push(...payload.batch);
        for (const frame of payload.batch) {
          if (frame.kind === "control") calls.order.push(`${frame.event.type} ${frame.event.mid}`);
        }
        return { accepted: true };
      },
      setToolOrder() {},
      close() { closed = true; },
    }),
  };
}

const helpers = () => ({ toMessages: (entry: SessionEntry) => (entry.type === "message" ? [entry.message] : []) });

async function until(check: () => unknown, what: string) {
  for (let i = 0; i < 400; i++) {
    if (check()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail(`timed out waiting for ${what}`);
}

async function managedPi(t: TestContext, { module = connector(), loadHelpers = async () => helpers(), env = {}, settle = true }: {
  module?: ReturnType<typeof connector>;
  loadHelpers?: () => Promise<PiHelpers>;
  env?: NodeJS.ProcessEnv;
  // Whether to wait for the attach to settle before handing the Pi to the test.
  settle?: boolean;
} = {}) {
  // How many requests reached the model: a request streamed with its signal already
  // aborted is never sent by a real provider.
  let modelRequests = 0;
  const host = await agentPi({ responses: async ({ signal }) => { if (!signal?.aborted) modelRequests++; return {}; } });
  const notices: { message: string; level: unknown }[] = [];
  // The tool definitions the extension registered, which the tests call as Pi would.
  const registered: Observed[] = [];
  let active: string[] | null = null;
  let activations = 0;
  let shutdowns = 0;
  Object.assign(host.pi, { getSettings: () => ({ compaction: { enabled: false }, cacheWarming: "off" }),
    getAllTools: () => [], getCommands: () => [], getActiveTools: () => active ?? [],
    registerTool: (tool: Observed) => registered.push(tool), setActiveTools: (names: string[]) => { active = names; activations++; } });
  Object.assign(host.ctx, { cwd: "/project", model: { provider: "test", id: "model", api: "test", contextWindow: 100_000, maxTokens: 8_000 },
    ui: { notify: (message: string, level: unknown) => notices.push({ message, level }) }, shutdown: () => { shutdowns++; } });
  host.manager.getSessionFile = () => "/project/session.jsonl";
  host.manager.sessionID = SESSION;
  const errors: unknown[] = [];
  const head = registerManagedHead(host.pi, { loadHelpers, onError: (error) => errors.push(error), retryMs: 5,
    headOptions: { env, launch: "ab".repeat(32), holder: { link: { origin: "http://127.0.0.1:1", token: randomBytes(32).toString("hex") } }, readVersion: async () => "1.6.0", connect: () => module.connection } });
  // Pi reads nothing from its RPC pipe until every session_start handler has returned, so
  // session_start must return whether or not the module has answered the open yet.
  const returned = await Promise.race([host.pi.emit("session_start", {}, host.ctx).then(() => true),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 200))]);
  // session_start only starts the attach; most tests begin once it has settled.
  if (settle) await head.started(SESSION);
  t.after(() => host.pi.emit("session_shutdown", {}, host.ctx));
  return { ...host, head, module, notices, errors, registered, returned, get active() { return active; },
    get activations() { return activations; }, get shutdowns() { return shutdowns; },
    get modelRequests() { return modelRequests; } };
}

test("a turn's end tells the module Pi wrote, and its run state is left to Pi's RPC pipe", async (t) => {
  const pi = await managedPi(t);
  pi.start("hello");
  await pi.idle();
  await until(() => pi.module.calls.wrote >= 1, "the turn's end told");
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(pi.module.calls.wrote, 1, "once for the turn");
  assert.deepEqual(pi.module.calls.state, [], "the extension reported Pi's loop state");
  assert.deepEqual(pi.errors, []);
});

test("the authorized resume command sends one hidden turn trigger, even when retried", async (t) => {
  const module = connector();
  const asked: string[] = [];
  module.connection.restart = async ({ trigger }) => {
    asked.push(trigger);
    return { accepted: trigger === "reserved" };
  };
  const pi = await managedPi(t, { module });
  const sent: unknown[] = [];
  Object.assign(pi.pi, { sendMessage(message: object, options: object) {
    sent.push({ message, options });
    pi.manager.append(fake<SessionEntry>({ type: "custom_message", id: "resume-mid", parentId: null,
      timestamp: "2026-10-30T00:00:00.000Z", ...message }));
  } });
  const resume = pi.pi.commands.get("thalamus-resume")!;
  await assert.rejects(resume.handler("arbitrary", pi.ctx), /thalamus_resume_not_authorized/);
  assert.deepEqual(sent, []);
  await resume.handler("reserved", pi.ctx);
  await resume.handler("reserved", pi.ctx);
  assert.deepEqual(asked, ["arbitrary", "reserved", "reserved"]);
  assert.deepEqual(sent, [{ message: { customType: "thalamus_resume", content: "", display: false,
    details: { trigger: "reserved" } }, options: { triggerTurn: true } }]);
});

test("step recording needs its dedicated switch folder and ignores the old discovery setting", async (t) => {
  for (const enabled of [true, false]) {
    await t.test(enabled ? "dedicated folder" : "unset", async (t) => {
      const root = mkdtempSync(join(tmpdir(), "pi-record-switch-"));
      t.after(() => rmSync(root, { recursive: true, force: true }));
      const out = join(root, "records");
      writeFileSync(join(root, "thalamus-step-records.json"), JSON.stringify({ until_ms: Date.now() + 60_000, dir: out }));
      const env = enabled ? { THALAMUS_PI_RECORD_SWITCH_DIR: root }
        : { THALAMUS_HEAD_DISCOVERY_FILE: join(root, "pi-heads.json") };
      const pi = await managedPi(t, { env });
      pi.start("hello");
      await pi.idle();
      if (enabled) await until(() => existsSync(join(out, SESSION)) && readdirSync(join(out, SESSION)).some((name) => name.endsWith(".json")), "the step record");
      else assert.equal(existsSync(out), false, "recording started without its dedicated variable");
      assert.deepEqual(pi.errors, []);
    });
  }
});

test("a turn's lifecycle reaches the module named by the entries Pi stored", async (t) => {
  const pi = await managedPi(t);
  pi.start("hello");
  await pi.idle();
  const types = () => pi.module.calls.events.filter((frame) => frame.kind === "control")
    .map((frame) => `${frame.event.type} ${frame.event.mid}`);
  await until(() => types().length >= 4, "the turn's controls").catch((error) => {
    throw new Error(`${error.message}; got ${JSON.stringify(pi.module.calls.events)}, errors ${pi.errors.map(String)}`);
  });
  assert.deepEqual(types(), ["message_started entry-1", "message_finished entry-1",
    "message_started entry-2", "message_finished entry-2"]);
  assert.equal(pi.module.calls.events.some((frame) => /^run_/.test(frame.event?.type ?? "")), false,
    "runs are the runner's to report");
  assert.deepEqual(pi.errors, []);
});

test("a turn's lifecycle reaches the module before it is told to read the entries that store it", async (t) => {
  // A slow events post: without the flush the turn-end call would overtake it, and the
  // runner would end the run before readers saw the reply's lifecycle.
  const pi = await managedPi(t, { module: connector({ eventsDelayMs: 40 }) });
  pi.start("hello");
  await pi.idle();
  await until(() => pi.module.calls.order.includes("wrote")
    && pi.module.calls.order.includes("message_finished entry-2"), "the turn-end call and the reply's lifecycle");
  const order = pi.module.calls.order;
  assert.ok(order.indexOf("message_finished entry-2") < order.indexOf("wrote"), JSON.stringify(order));
  assert.deepEqual(pi.errors, []);
});

// The module gives Pi its messages over Pi's RPC pipe: a watch reply, even one an older
// module wrote with deliveries in it, never makes the extension send Pi anything.
test("a watch reply never sends Pi a message", async (t) => {
  const pi = await managedPi(t);
  pi.module.offer({ seq: 1, pushes: [{ kind: "deliver", id: "d1",
    request: { delivery_id: "d1", class: "queue", text: "from the phone" } }] });
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.deepEqual(pi.sends, []);
  assert.deepEqual(pi.errors, []);
});

// An extension's own message is stored as a `custom_message` entry that holds no message
// object: its lifecycle is named by that entry, and later runs stream.
test("an extension message's lifecycle is named by its stored entry, and the next run still streams", async (t) => {
  const pi = await managedPi(t);
  pi.pi.sendMessage({ customType: "cortexkit:note", content: "NOTE 3", display: true }, { triggerTurn: true });
  await until(() => pi.manager.getEntry("entry-1"), "the extension message stored");
  await pi.idle();
  pi.start("hello");
  await pi.idle();
  const controls = () => pi.module.calls.events.filter((frame) => frame.kind === "control")
    .map((frame) => `${frame.event.type} ${frame.event.mid}`);
  await until(() => controls().length >= 8, "both runs' controls").catch((error) => {
    throw new Error(`${error.message}; got ${JSON.stringify(controls())}, errors ${pi.errors.map(String)}`);
  });
  assert.equal(pi.manager.getEntry("entry-1")?.type, "custom_message");
  assert.deepEqual(controls(), ["message_started entry-1", "message_finished entry-1",
    "message_started entry-2", "message_finished entry-2",
    "message_started entry-3", "message_finished entry-3",
    "message_started entry-4", "message_finished entry-4"]);
  assert.deepEqual(pi.errors, []);
});

test("the plan's tools run in the module and its system text replaces Pi's prompt", async (t) => {
  const opened = { system_text: "You are WERNI.", tools: [
    { name: "read", module_id: "aft", description: "Read a file", input_schema: { type: "object", properties: { path: { type: "string" } } } },
    { name: "ctx_search", module_id: "magic-context", description: "Search", input_schema: { type: "object", properties: {} } },
  ] };
  const module = connector({ opened, toolReply: (payload) => payload.tool === "read"
    ? { result: { outcome: "completed", result: { content: [{ type: "text", text: "file body" }] } } }
    : { result: { outcome: "provider_error", code: "no_results", message: "nothing" } } });
  const pi = await managedPi(t, { module });
  assert.deepEqual(pi.registered.map((tool) => tool.name), ["read", "ctx_search"]);
  assert.deepEqual(pi.active, ["read", "ctx_search"], "Pi's own tools stayed active");
  const [prompt] = (await pi.pi.emit("before_agent_start", {}, pi.ctx)).filter(Boolean);
  assert.deepEqual(prompt, { systemPrompt: "You are WERNI." });

  const read = pi.registered.find((tool) => tool.name === "read");
  const result = await read.execute("call-1", { path: "a.txt" }, undefined, undefined, pi.ctx);
  assert.deepEqual(result.content, [{ type: "text", text: "file body" }]);
  assert.deepEqual(pi.module.calls.tool[0].payload, { call_id: "call-1", tool: "read", args: { path: "a.txt" } });
  // A call that ended without a result is a failed call in Pi.
  const search = pi.registered.find((tool) => tool.name === "ctx_search");
  await assert.rejects(search.execute("call-2", {}, undefined, undefined, pi.ctx), /no_results/);
});

test("an accepted submit refuses only its own turn even without a run-start answer", async (t) => {
  const submit = { name: "submit_result", input_schema: { type: "object" } };
  let accepted = false;
  const module = connector({ opened: { tools: [submit] }, surface: () => { throw new Error("offline"); },
    toolReply: () => accepted ? { run_over: true, result: { outcome: "completed", result: {} } }
      : { accepted: false, reason: "skipped_after_submit" } });
  const host = await managedPi(t, { module });
  const { pi, ctx } = host;
  const execute = host.registered[0].execute;
  const context = async () => (await pi.emit("context", { messages: [] }, ctx)).filter(Boolean);
  let aborts = 0;
  ctx.abort = () => { aborts++; };

  await pi.emit("before_agent_start", {}, ctx);
  await pi.emit("agent_start", {}, ctx);
  await assert.rejects(execute("skipped", {}, undefined, undefined, ctx), /skipped_after_submit/);
  assert.deepEqual(await context(), []);
  accepted = true;
  await execute("accepted", {}, undefined, undefined, ctx);
  assert.deepEqual(await context(), [{ messages: [] }]);
  assert.equal(aborts, 1);
  await pi.emit("agent_end", { messages: [], willRetry: false }, ctx);

  assert.deepEqual(await context(), [], "agent_end dropped the mark");
  await pi.emit("before_agent_start", {}, ctx);
  await pi.emit("agent_start", {}, ctx);
  assert.deepEqual(await context(), []);
  assert.equal(aborts, 1);
});

test("a session whose Pi helpers can't load hands nothing over, and Pi is asked to shut down", async (t) => {
  const pi = await managedPi(t, { loadHelpers: async () => { throw new Error("pi_host_package_unresolved"); } });
  assert.equal(pi.notices.length, 1);
  assert.match(pi.notices[0].message, /helpers could not be loaded; Pi shuts down/);
  assert.equal(pi.notices[0].level, "error");
  assert.equal(pi.shutdowns, 1);
  pi.start("hello");
  await pi.idle();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(pi.module.calls.wrote, 0);
  assert.deepEqual(pi.module.calls.state, []);
});

// A Pi its holder marks as a managed head runs nothing of its own while it isn't attached:
// its agent start is aborted and every tool call blocked. A Pi without the mark is left
// as it was.
test("an unattached managed head runs no agent and no tool; an unmarked Pi is left alone", async (t) => {
  for (const marked of [true, false]) {
    const module = connector();
    Object.assign(module.connection, { open: async () => { throw Object.assign(new Error("refused"), { code: "plan_refused" }); } });
    const pi = await managedPi(t, { module, env: marked ? { THALAMUS_MANAGED_HEAD: "demo" } : {} });
    let aborts = 0;
    Object.assign(pi.ctx, { abort: () => { aborts++; } });
    await pi.pi.emit("before_agent_start", {}, pi.ctx);
    const answers: Observed[] = await pi.pi.emit("tool_call", { toolName: "read", toolCallId: "c1", input: {} }, pi.ctx);
    const blocked = answers.some((answer) => answer?.block === true);
    assert.equal(aborts, marked ? 1 : 0, `agent start aborted (marked: ${marked})`);
    assert.equal(blocked, marked, `tool call blocked (marked: ${marked})`);
  }
});

// Behind the run-level stop above, the request itself is refused: a run that reaches a
// model request without passing `before_agent_start` (this stand-in Pi emits none) still
// sends nothing while the managed head is unattached. A Pi without the mark sends Pi's own
// request unchanged.
test("an unattached managed head's model request is refused before it reaches the model", async (t) => {
  for (const marked of [true, false]) {
    const module = connector();
    Object.assign(module.connection, { open: async () => { throw Object.assign(new Error("refused"), { code: "plan_refused" }); } });
    const pi = await managedPi(t, { module, env: marked ? { THALAMUS_MANAGED_HEAD: "demo" } : {} });
    pi.start("hello");
    await pi.idle();
    assert.equal(pi.modelRequests, marked ? 0 : 1, `requests that reached the model (marked: ${marked})`);
    const refused = pi.notices.filter((notice) => /refused this model step \(thalamus_head_unattached\)/.test(notice.message));
    assert.equal(refused.length, marked ? 1 : 0, `refusal notices (marked: ${marked})`);
  }
});

test("an attached managed head runs its agent and tools as usual", async (t) => {
  const pi = await managedPi(t, { env: { THALAMUS_MANAGED_HEAD: "demo" } });
  let aborts = 0;
  Object.assign(pi.ctx, { abort: () => { aborts++; } });
  await pi.pi.emit("before_agent_start", {}, pi.ctx);
  assert.equal(aborts, 0);
  pi.start("hello");
  await pi.idle();
  await until(() => pi.module.calls.wrote >= 1, "the turn's end told to the module");
});

test("a Pi started on a withdrawn model list sends no request", async (t) => {
  const folder = mkdtempSync(join(tmpdir(), "catalog-trust-"));
  t.after(() => rmSync(folder, { recursive: true }));
  const path = join(folder, "trust.json");
  const env = { [TRUST_ENV]: path, [TRUST_ID_ENV]: "a" };
  for (const [state, sent] of [["verified", 1], ["withdrawn", 0]] as const) {
    writeFileSync(path, JSON.stringify({ format: "cortexkit-catalog-trust/v1", state, id: "a" }));
    const pi = await managedPi(t, { env });
    pi.start("hello");
    await pi.idle();
    assert.equal(pi.modelRequests, sent, state);
  }
});

// An open the module answers only when the test says: `answer()` attaches the session with
// `opened` in the reply, `refuse(code)` declines it.
function heldOpen(module: ReturnType<typeof connector>, opened: object) {
  let answer!: () => void;
  let refuse!: (code: string) => void;
  let opens = 0;
  const settled = new Promise<void>((resolve, reject) => {
    answer = resolve;
    refuse = (code) => reject(Object.assign(new Error(code), { code }));
  });
  settled.catch(() => {});
  Object.assign(module.connection, { open: async () => {
    opens++;
    await settled;
    return { lineage: "line", first_ordinal: 0, seq: 0, run_control: "rpc", ...opened };
  } });
  return { answer, refuse, get opens() { return opens; } };
}

// Whether `promise` is still unsettled a little while later.
function stillPending(promise: Promise<unknown>) {
  return Promise.race([promise.then(() => false, () => false),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(true), 50))]);
}

const PLAN = { system_text: "You are WERNI.", surface_generation: 0, tools: [
  { name: "read", module_id: "aft", description: "Read a file", input_schema: { type: "object", properties: { path: { type: "string" } } } },
] };

// Pi reads its RPC pipe only once session_start has returned, and the module answers the
// open only once it has heard from Pi over that pipe: session_start must not wait for the
// open. The session is set up when the open is answered, and once for each attach.
test("session_start returns before the open is answered; the session is set up once per attach, not before", async (t) => {
  const module = connector();
  const open = heldOpen(module, PLAN);
  let loads = 0;
  const pi = await managedPi(t, { module, settle: false, loadHelpers: async () => { loads++; return helpers(); } });
  assert.equal(pi.returned, true, "session_start waited for the module to answer the open");
  assert.equal(open.opens, 1);
  assert.equal(await stillPending(pi.head.started(SESSION)), true);
  assert.equal(loads, 0, "Pi's helpers loaded before the session attached");
  assert.equal(pi.registered.length, 0, "the plan's tools were installed before the session attached");
  assert.equal(pi.activations, 0);
  assert.equal(pi.module.watches, 0, "the module's watch started before the session attached");

  open.answer();
  await pi.head.started(SESSION);
  assert.equal(loads, 1);
  assert.deepEqual(pi.registered.map((tool) => tool.name), ["read"]);
  assert.deepEqual(pi.active, ["read"]);
  assert.equal(pi.activations, 1);
  await until(() => pi.module.watches === 1, "the module's watch");

  // Another session_start of the attached session opens nothing and sets nothing up again.
  await pi.pi.emit("session_start", {}, pi.ctx);
  await pi.head.started(SESSION);
  assert.equal(open.opens, 1);
  assert.equal(loads, 1);
  assert.equal(pi.activations, 1);

  // Started again after its shutdown, the session attaches again and is set up once more.
  await pi.pi.emit("session_shutdown", {}, pi.ctx);
  await pi.pi.emit("session_start", {}, pi.ctx);
  await pi.head.started(SESSION);
  assert.equal(open.opens, 2);
  assert.equal(loads, 2);
  assert.equal(pi.activations, 2);
  await until(() => pi.module.watches === 2, "the second attach's watch");
  assert.deepEqual(pi.errors, []);
});

// While the attach is still settling, a managed head's run and any message sent to it wait
// for it, its tool calls are blocked and its window never starts. Declined, the run is
// stopped with nothing sent; attached, the run goes on with the plan's text and tools in
// place. Interactive input meets the pre-user hooks; RPC input has already passed the
// module's delivery path and does not repeat those hooks. A watch never delivers text.
test("until it attaches, a managed head's run waits, its tool calls are blocked and its window waits", async (t) => {
  for (const outcome of ["declined", "attached"] as const) {
    const module = connector();
    const open = heldOpen(module, PLAN);
    const pi = await managedPi(t, { module, settle: false, env: { THALAMUS_MANAGED_HEAD: "demo" } });
    let aborts = 0;
    Object.assign(pi.ctx, { abort: () => { aborts++; } });
    pi.module.offer({ seq: 1, pushes: [{ kind: "deliver", id: "d1",
      request: { delivery_id: "d1", class: "queue", text: "from the phone" } }] });
    const run = pi.pi.emit("before_agent_start", {}, pi.ctx);
    assert.equal(await stillPending(run), true, `a run started before the session attached (${outcome})`);
    const typed = pi.pi.emit("input", { type: "input", text: "hello", source: "interactive" }, pi.ctx);
    assert.equal(await stillPending(typed), true, `a message went on before the session attached (${outcome})`);
    const rpc = pi.pi.emit("input", { type: "input", text: "already admitted", source: "rpc" }, pi.ctx);
    assert.equal(await stillPending(rpc), true, `an RPC input went on before the session attached (${outcome})`);
    const answers: Observed[] = await pi.pi.emit("tool_call", { toolName: "read", toolCallId: "c1", input: {} }, pi.ctx);
    assert.equal(answers.some((answer) => answer?.block === true), true, `a tool call ran before the session attached (${outcome})`);
    assert.equal(aborts, 0);
    assert.equal(pi.module.watches, 0);
    assert.deepEqual(pi.sends, [], `a delivery reached Pi before the session attached (${outcome})`);

    if (outcome === "declined") open.refuse("plan_refused");
    else open.answer();
    const results = await run;
    await typed;
    await rpc;
    if (outcome === "declined") {
      assert.equal(aborts, 1, "an unattached managed head's run went on");
      assert.equal(pi.module.calls.preUser.length, 0);
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert.equal(pi.module.watches, 0);
      assert.deepEqual(pi.sends, []);
    } else {
      assert.equal(aborts, 0);
      assert.deepEqual(results.filter(Boolean), [{ systemPrompt: "You are WERNI." }]);
      assert.deepEqual(pi.active, ["read"], "the run started without the plan's tools");
      assert.deepEqual(pi.module.calls.preUser.map((call) => call.blocks), [["hello"]], "the message passed by the pre-user hooks");
      await until(() => pi.module.watches === 2, "the offered state consumed and one live watch waiting");
      assert.deepEqual(pi.sends, [], "a watch delivered a message instead of Pi's RPC pipe");
    }
  }
});

// A turn-end call the module didn't answer is tried again: the entries are in Pi's
// journal either way, and the module also reads it when Pi's run state changes.
test("a turn-end call that fails is tried again", async (t) => {
  const module = connector();
  let failures = 2;
  const wrote = module.connection.wrote;
  module.connection.wrote = async () => {
    if (failures-- > 0) throw new Error("unreachable");
    return wrote();
  };
  const pi = await managedPi(t, { module });
  pi.start("hello");
  await pi.idle();
  await until(() => pi.module.calls.wrote >= 1, "the turn-end call got through");
  assert.deepEqual(pi.errors, []);
});

test("each run's surface hands the auth plugin the run's cache policy, and one listing none clears it", async (t) => {
  let cache: unknown = { ttl: "long", keep_warm: "auto" };
  const pi = await managedPi(t, { module: connector({ surface: () => ({ cache }) }) });
  type Handle = { cache(): unknown };
  const routing = (globalThis as { [key: symbol]: (id: string) => Handle | null })[Symbol.for("cortexkit.routing")]!;
  assert.equal(routing(SESSION)!.cache(), null, "nothing is listed before a run starts");
  await pi.pi.emit("before_agent_start", {}, pi.ctx);
  assert.deepEqual(routing(SESSION)!.cache(), { ttl: "long", keep_warm: "auto" });
  cache = null;
  await pi.pi.emit("before_agent_start", {}, pi.ctx);
  assert.equal(routing(SESSION)!.cache(), null, "a run whose plan names no policy leaves the plugin's settings");
  assert.deepEqual(pi.errors, []);
});
