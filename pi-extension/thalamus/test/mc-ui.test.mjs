import assert from "node:assert/strict";
import test from "node:test";
import { createServer } from "node:http";
import { mkdtemp, readFile, cp, rm, mkdir, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { createMcUi, COMMANDS } from "../../mc-ui/controller.mjs";
import { moduleUiTransport } from "../../mc-ui/transport.mjs";
import { formatRead, footerText } from "../../mc-ui/presentation.mjs";
import { parse } from "../../mc-ui/grammar.mjs";
import { createBridge } from "../bridge.mjs";
import thalamus from "../index.mjs";
import { fakeModule, settingsFor, fakePi, SESSION } from "./helpers.mjs";

const target = { session: SESSION, scope_epoch: 4, project_generation: 1, lineage_generation: 1 };
const supported = { support: "supported" };
const unsupported = { support: "unsupported", reason: "Rust runner unavailable" };
const capabilities = () => ({ schema_version: "1", ui_capabilities: Object.fromEntries(COMMANDS.map((c) => [`command/${c}`, supported])),
  manual_tasks: ["verify"], full_recomp: unsupported, partial_recomp: unsupported, wrapup: unsupported });
const read = (model, value = {}) => ({ model, read: { schema_version: "1",
  provenance: { authority: "mc", source: "fake MC", project_generation: 1, config_generation: 1 },
  generation: 7, as_of_ms: 1000, state: "available", value } });
const event = (overrides = {}) => ({ kind: "event", value: { schema_version: "1", event_id: "event-1", sequence: 1,
  target, kind: "terminal", title: "MC result", text: "UI_ONLY_RESULT", level: "info", job_id: "job-1",
  currentness: { policy: "current_until_withdrawn", notice_id: "notice-1" }, read_model_generation: 7,
  details: { job_state: { state: "completed", value: {} } }, rpcDisplay: { format: "text" }, ...overrides } });
const deferred = () => { let resolve; const promise = new Promise((r) => { resolve = r; }); return { promise, resolve }; };

async function setup(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), "pi-mc-ui-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const commands = new Map(), handlers = new Map(), entries = [], history = [], output = [], overlays = [], footers = [], acks = [], requests = [], streams = [];
  let binding = { root, target }, caps = capabilities(), todo = read("todos", { items: [] });
  const pi = {
    on(name, fn) { if (!handlers.has(name)) handlers.set(name, []); handlers.get(name).push(fn); },
    registerCommand(name, value) { commands.set(name, value); },
    registerEntryRenderer(name, renderer) { this.renderer = renderer; },
    async appendEntry(customType, data) { entries.push({ type: "custom", customType, data: structuredClone(data) }); },
    sendMessage(value) { history.push(value); },
  };
  const context = { cwd: root, hasUI: options.mode !== "headless", sessionManager: {
    getSessionId: () => target.session, getEntries: () => entries,
  }, ui: {
    async notify(text, level) { output.push({ text, level }); },
    setFooter(factory) { footers.push(factory?.().render(100).join("\n")); },
    setStatus(_key, text) { footers.push(text); },
    async custom(factory, overlayOptions) { const component = factory(null, null, null, () => {});
      overlays.push({ text: component.render(500).join("\n"), options: overlayOptions }); },
  } };
  const transport = {
    async binding() { return binding; },
    async request(active, operation, params, commandId) {
      requests.push({ binding: structuredClone(active), operation, params, commandId });
      const override = await options.respond?.(operation, params, commandId);
      if (override) return override;
      if (operation === "mc.ui_capabilities") return { kind: "capabilities", value: caps };
      if (operation === "mc.read_todos") return { kind: "read", value: todo };
      if (operation.startsWith("mc.read_")) return { kind: "read", value: read(operation.slice(8)) };
      if (operation === "mc.job_read") return { kind: "job", value: { job_id: params.job_id, state: { state: "running" } } };
      return { kind: "admission", value: { result: "completed", value: { message: "UI_ONLY_COMMAND" } } };
    },
    async ack(session, ack) { acks.push({ session, ...ack }); },
    async stream(session, after, signal, consume) {
      streams.push({ session, after, consume });
      if (!signal.aborted) await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
    },
  };
  const controller = createMcUi({ enabled: true, mode: "tui", persistEntries: true, ...options, transport: options.transport ?? transport,
    output: options.output ?? (async (value) => { output.push(value); }) });
  controller.register(pi);
  t.after(() => controller.close());
  return { controller, pi, context, entries, history, output, overlays, footers, acks, requests, streams, commands, handlers,
    binding: (value) => { binding = value; }, caps: (value) => { caps = value; }, todo: (value) => { todo = value; },
    command: (name, args = "") => commands.get(name).handler(args, context),
    text: () => JSON.stringify({ output, overlays, entries }), root };
}

test("Pi grammar staged copy is byte-identical and standalone import works", async (t) => {
  const shared = await readFile(new URL("../../../opencode-plugin/thalamus/mc-ui/grammar.mjs", import.meta.url));
  assert.deepEqual(await readFile(new URL("../../mc-ui/grammar.mjs", import.meta.url)), shared);
  const cases = JSON.parse(await readFile(new URL("../../../opencode-plugin/thalamus/mc-ui/grammar-cases.json", import.meta.url)));
  for (const row of cases) for (const host of row.host === "both" ? ["opencode", "pi"] : [row.host]) {
    assert.deepEqual(parse(host, row.command, row.args), row.expected);
  }
  const root = await mkdtemp(join(tmpdir(), "pi-staged-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  await cp(new URL("../../mc-ui/", import.meta.url), join(root, "mc-ui"), { recursive: true });
  await cp(new URL("../", import.meta.url), join(root, "thalamus"), { recursive: true });
  const extension = await import(pathToFileURL(join(root, "thalamus/index.mjs")));
  assert.equal(typeof extension.default, "function");
});

test("Pi UI off preserves exactly the pre-existing command set and registers no surfaces", async (t) => {
  const h = await setup(t, { enabled: false });
  assert.equal(h.commands.size, 0);
  assert.equal(h.pi.renderer, undefined);
  assert.equal(h.entries.length, 0);
  assert.equal(h.footers.length, 0);
  assert.equal(h.overlays.length, 0);
  assert.equal(h.output.length, 0);
  assert.equal(h.requests.length, 0);
  assert.equal(h.streams.length, 0);
  assert.equal(h.handlers.size, 0);
  const previous = fakePi(), current = fakePi();
  createBridge().register(previous.api);
  thalamus(current.api);
  assert.deepEqual([...current.commands.keys()].sort(), [...previous.commands.keys()].sort());
  assert.deepEqual([...current.commands.keys()], ["thalamus-notice"]);
  assert.deepEqual([...current.handlers].map(([name, handlers]) => [name, handlers.length]),
    [...previous.handlers].map(([name, handlers]) => [name, handlers.length]));
});

test("Pi enabled unsupported commands explain the refusal without internal terms", async (t) => {
  const h = await setup(t, { mode: "rpc", respond(operation) {
    if (operation === "mc.read_embed") throw Object.assign(new Error("unsupported_ui_capability"),
      { source: "relay", code: "unsupported_ui_capability" });
  } });
  const caps = capabilities();
  caps.ui_capabilities["command/ctx-dream"] = { support: "unsupported", reason: "capability not declared" };
  h.caps(caps);
  for (const [name, args] of [["ctx-dream", ""], ["ctx-recomp", ""], ["ctx-recomp", "1-2"], ["ctx-wrapup", ""], ["ctx-embed", ""]]) {
    await h.command(name, args);
  }
  assert.equal(h.output.length, 5);
  for (const notice of h.output) {
    assert.match(notice.text, /not supported by .*Magic Context/);
    assert.doesNotMatch(notice.text, /capabilit|production|admission|relay\/|unsupported_ui/);
    assert.equal(notice.details.code, "unsupported_ui_capability");
  }
  assert.equal(h.output[0].details.reason, "capability not declared");
});

test("Pi TUI commands and ctx-status results never reach model history", async (t) => {
  const h = await setup(t);
  await h.command("ctx-embed", "start");
  await h.controller.consume(event());
  assert.equal(h.history.length, 0);
  const nextProviderRequest = JSON.stringify({ messages: [{ role: "user", content: "next real user input" }, ...h.history] });
  assert.doesNotMatch(nextProviderRequest, /ctx-|UI_ONLY/);
  assert(h.entries.some((e) => e.customType === "ctx-status" && e.data.event_id === "event-1"));
  assert.match(h.pi.renderer(h.entries.find((e) => e.customType === "ctx-status")).render(100).join("\n"), /UI_ONLY_COMMAND/);
  await h.command("ctx-status");
  assert(h.overlays.length > 0);
  assert(h.footers.length > 0);
});

test("Pi RPC commands emit structured text without messages or model turns", async (t) => {
  const h = await setup(t, { mode: "rpc", persistEntries: false });
  await h.command("ctx-status");
  await h.controller.consume(event());
  assert.equal(h.history.length, 0);
  assert.equal(h.entries.filter((e) => e.customType === "ctx-status").length, 0);
  assert.equal(h.overlays.length, 0);
  assert(h.output.some((o) => o.rpcDisplay?.format === "text"));
  assert.equal(h.acks[0].outcome, "shown");
  await h.command("ctx-status", "diagnostics");
  assert.match(h.text(), /invalid_arguments/);
});

test("Pi push acknowledges only after native presentation completes", async (t) => {
  const gate = deferred(), entered = deferred();
  const h = await setup(t, { mode: "rpc", output: async (notice) => {
    if (notice.event_id) { entered.resolve(); await gate.promise; }
  } });
  await h.command("ctx-status");
  const pending = h.controller.consume(event());
  await entered.promise;
  assert.equal(h.acks.length, 0);
  gate.resolve();
  await pending;
  assert.equal(h.acks[0].outcome, "shown");
  await h.controller.consume(event());
  assert.equal(h.acks.length, 2);
});

test("Pi failed presentation is not acknowledged and replay remains possible", async (t) => {
  let fail = true;
  const h = await setup(t, { mode: "rpc", output: async (notice) => {
    if (notice.event_id && fail) throw new Error("native UI unavailable");
  } });
  await h.command("ctx-status");
  await assert.rejects(h.controller.consume(event()), /native UI unavailable/);
  assert.equal(h.acks.length, 0);
  fail = false;
  await h.controller.consume(event());
  assert.equal(h.acks[0].outcome, "shown");
});

test("Pi push suppresses old session epoch and withdrawn events and resyncs gaps", async (t) => {
  const h = await setup(t);
  await h.command("ctx-status");
  await h.controller.consume(event({ target: { ...target, session: "old" } }));
  await h.controller.consume(event({ event_id: "old-epoch", sequence: 2, target: { ...target, scope_epoch: 1 } }));
  await h.controller.consume(event({ event_id: "withdrawn", sequence: 3, kind: "withdrawn" }));
  assert(h.acks.every((a) => a.outcome === "suppressed"));
  assert.doesNotMatch(h.text(), /UI_ONLY_RESULT/);
  await h.controller.consume(event({ event_id: "after-gap", sequence: 9 }));
  assert.match(h.text(), /resynchroniz/);
  assert.equal(h.requests.filter((r) => r.operation === "mc.read_sidebar").length, 2);
});

test("Pi todos unavailable is never a known empty snapshot", async (t) => {
  const h = await setup(t);
  h.todo({ model: "todos", read: { ...read("todos").read, state: "unknown", reason: "Store unavailable", last_known: null } });
  await h.command("todos", "ignored words");
  assert.match(h.text(), /Store unavailable/);
  assert.doesNotMatch(h.text(), /no todos|known empty/);
  h.todo(read("todos", { items: [] }));
  await h.command("todos");
  assert.match(h.text(), /known empty/);
  assert.match(h.text(), /fake MC.*generation 7/);
  h.todo(read("todos", { items: [{ id: "todo-1", text: "finish", state: "in_progress", priority: "high" }] }));
  await h.command("todos");
  assert.match(h.text(), /in_progress \(1\)/);
});

test("Pi headless todos refuses UI requirement and named runners never start unsupported work", async (t) => {
  const h = await setup(t, { mode: "headless" });
  const caps = capabilities(); caps.ui_capabilities["command/ctx-dream"] = unsupported; h.caps(caps);
  for (const [name, args] of [["todos", ""], ["ctx-dream", ""], ["ctx-recomp", ""], ["ctx-recomp", "1-2"], ["ctx-wrapup", ""]]) await h.command(name, args);
  assert.match(h.text(), /todos: an interactive interface is required/);
  for (const name of ["dream", "recomp full", "recomp range", "wrapup"]) assert(h.text().includes(name));
  assert.doesNotMatch(h.text(), /started/);
  assert(!h.requests.some((r) => ["mc.dream", "mc.recomp_preview", "mc.recomp_start", "mc.wrapup", "mc.read_todos"].includes(r.operation)));
});

test("Pi cd invalidates confirmation and refuses the old binding", async (t) => {
  let previews = 0;
  const h = await setup(t, { respond(operation) {
    if (operation === "mc.recomp_preview") { previews++; return { kind: "admission", value: { result: "completed", value: {
      confirmation: { token: "source-bound", target, source_generation: 7, effective_range: { start: 1, end: 4 },
        expires_at_ms: Date.now() + 60_000, compartment_ids: ["c1"], protected_tail_id: "tail" },
    } } }; }
  } });
  const caps = capabilities(); caps.full_recomp = supported; h.caps(caps);
  await h.command("ctx-recomp");
  assert.equal(previews, 1);
  const other = join(h.root, "other"); await mkdir(other);
  h.context.cwd = other;
  const before = h.requests.length;
  await h.command("ctx-recomp");
  assert.match(h.text(), /Magic Context is not connected to the current project/);
  assert.equal(h.requests.length, before, "old project binding remained usable after cd");
  h.binding({ root: other, target: { ...target, project_generation: 2 } });
  await h.command("ctx-recomp");
  assert.equal(previews, 2, "old confirmation survived a directory change");
  assert(!h.requests.some((r) => r.operation === "mc.recomp_start"));
});

test("Pi binding accepts another spelling of the admitted project directory", async (t) => {
  // macOS names one temporary folder both /var/... and /private/var/...; the module may
  // report either. A symlink reproduces that on every platform.
  const h = await setup(t);
  const real = join(h.root, "real"); await mkdir(real);
  const alias = join(h.root, "alias"); await symlink(real, alias);
  h.binding({ root: alias, target });
  h.context.cwd = real;
  await h.command("ctx-status");
  assert.doesNotMatch(h.text(), /not connected to the current project/);
  assert(h.requests.some((r) => r.operation.startsWith("mc.read_")), "the same directory was refused");
});

test("Pi repeat confirmation expires and never expands a partial operation", async (t) => {
  let clock = 1000;
  const h = await setup(t, { now: () => clock, respond(operation) {
    if (operation === "mc.recomp_preview") return { kind: "admission", value: { result: "completed", value: {
      confirmation: { target, token: "range-token", effective_range: { start: 1, end: 10 }, expires_at_ms: clock + 100_000 },
    } } };
  } });
  const caps = capabilities(); caps.partial_recomp = supported; h.caps(caps);
  await h.command("ctx-recomp", "2-8");
  clock += 60_001;
  await h.command("ctx-recomp", "2-8");
  assert.equal(h.requests.filter((r) => r.operation === "mc.recomp_start").length, 0);
  await h.command("ctx-recomp", "2-8");
  assert.equal(h.requests.filter((r) => r.operation === "mc.recomp_start").length, 1);
  assert(h.requests.filter((r) => r.operation === "mc.recomp_preview").every((r) => r.params.plan.mode === "range"));
});

test("Pi flush reports pending then drained only after adapter handoff and job read", async (t) => {
  const handoff = deferred(), reached = deferred();
  const h = await setup(t, { mode: "rpc", respond: async (operation, params) => {
    if (operation === "mc.flush") return { kind: "admission", value: { result: "completed", value: {
      pending: { count: 3, tag_ids: ["t1", "t2", "t3"] }, job_id: "flush-1",
      obligations: ["materialize", "history_refresh", "system_refresh"],
    } } };
    if (operation === "mc.flush_handoff") {
      assert.deepEqual(params, { job_id: "flush-1", obligations: ["materialize", "history_refresh", "system_refresh"] });
      reached.resolve(); await handoff.promise;
    }
    if (operation === "mc.job_read") return { kind: "job", value: { job_id: "flush-1", state: { state: "drained", value: { count: 3 } } } };
  } });
  const pending = h.command("ctx-flush", "ignored legacy argument");
  await reached.promise;
  assert.match(h.text(), /flush queued: 3 pending/);
  assert.doesNotMatch(h.text(), /flushed|flush drained/);
  assert.equal(h.requests.filter((r) => r.operation === "mc.job_read").length, 0);
  handoff.resolve(); await pending;
  assert.match(h.text(), /flush drained: 3/);
  assert.doesNotMatch(h.text(), /flushed/);
  assert.deepEqual(h.requests.slice(-2).map((r) => r.operation), ["mc.flush_handoff", "mc.job_read"]);
});

test("Pi flush supersession and legacy reply do not fabricate completion", async (t) => {
  let legacy = false;
  const h = await setup(t, { respond(operation) {
    if (operation === "mc.flush") return { kind: "admission", value: { result: "completed", value: legacy ?
      { queued_drops_processed: 3, refresh_armed: { history: true } } :
      { pending: { count: 2, tag_ids: ["a", "b"] }, job_id: "flush", obligations: ["history_refresh"] } } };
    if (operation === "mc.job_read") return { kind: "job", value: { state: { state: "superseded" } } };
  } });
  await h.command("ctx-flush"); assert.match(h.text(), /flush superseded/);
  legacy = true;
  await h.command("ctx-flush"); assert.match(h.text(), /initial reply does not confirm completion/);
  assert.doesNotMatch(h.text(), /flush drained|flushed/);
});

test("Pi headless dream waits for terminal push while real bridge step hooks stay live", async (t) => {
  const module = await fakeModule(); t.after(() => module.close());
  const host = fakePi();
  const bridge = createBridge({ settings: settingsFor(module.url) }); bridge.register(host.api);
  const reached = deferred();
  const h = await setup(t, { mode: "headless", respond(operation, params, commandId) {
    if (operation === "mc.dream") return { kind: "admission", value: { result: "accepted", command_id: commandId, job_id: "job-1" } };
    if (operation === "mc.job_read") {
      reached.resolve();
      return { kind: "job", value: { job_id: "job-1", state: { state: completedState ? "completed" : "running" } } };
    }
  } });
  host.api.appendEntry = h.pi.appendEntry;
  h.controller.register(host.api);
  let completedState = false;
  let completed = false;
  const waiting = host.commands.get("ctx-dream").handler("verify", h.context).then(() => { completed = true; });
  await reached.promise;
  assert.equal(completed, false);
  assert.equal((await host.step()).sent, true);
  assert.equal(completed, false, "dream must not hold or complete with a model step");
  completedState = true;
  await h.controller.consume(event());
  await waiting;
  assert.equal(completed, true);
  assert.equal(h.history.length, 0);
  assert.equal(host.sent.length, 0);
});

test("Pi read states and footer keep unknown disabled paused stale and sentinels distinct", () => {
  const base = read("status", { ttl: -1, ttl0: 0, schema: null, enabled: false }).read;
  const states = ["unknown", "disabled", "paused", "error"];
  for (const state of states) assert.match(formatRead("status", { ...base, state, reason: state }), new RegExp(state));
  assert.match(formatRead("status", base, true), /stale/);
  assert.match(formatRead("status", base), /-1/);
  assert.match(formatRead("status", base), /null/);
  assert.match(footerText(base, false), /unknown pressure/);
  assert.equal(footerText({ ...base, value: { guarded_pressure: { input: 100, percent: 34 }, historian_state: "paused" } }, false), "mc: 100 (34%) · paused");
  assert.equal(footerText({ ...base, state: "disabled" }, false), "mc: disabled");
});

test("Pi replay deduplicates durable native entries across restart", async (t) => {
  const h = await setup(t);
  await h.command("ctx-status");
  await h.controller.consume(event());
  const count = h.entries.filter((e) => e.customType === "ctx-status").length;
  const acks = [], resumes = [];
  const restarted = createMcUi({ enabled: true, mode: "tui", persistEntries: true,
    resolveBinding: async () => ({ root: h.root, target }), transport: {
      async request(_binding, operation) {
        return operation === "mc.ui_capabilities" ? { kind: "capabilities", value: capabilities() } : { kind: "read", value: read(operation.slice(8)) };
      },
      async stream(_session, after, signal) { resumes.push(after); if (!signal.aborted) await new Promise((r) => signal.addEventListener("abort", r, { once: true })); },
      async ack(_session, ack) { acks.push(ack); },
    } });
  restarted.register(h.pi); t.after(() => restarted.close());
  await h.commands.get("ctx-status").handler("", h.context);
  await restarted.consume(event());
  assert.equal(h.entries.filter((e) => e.customType === "ctx-status").length, count);
  assert.equal(acks[0].outcome, "persisted");
  assert.deepEqual(resumes, [1]);
});

test("Pi reconnect resumes from last ack and marks stale without inventing job completion", async (t) => {
  let connections = 0;
  const reached = deferred(), resumes = [], acks = [];
  const h = await setup(t, { mode: "rpc", transport: {
    async binding() { return { root: h.root, target }; },
    async request(_binding, operation) { return operation === "mc.ui_capabilities" ?
      { kind: "capabilities", value: capabilities() } : { kind: "read", value: read(operation.slice(8)) }; },
    async ack(_session, ack) { acks.push(ack); },
    async stream(_session, after, signal, consume) {
      resumes.push(after);
      if (++connections === 1) { await consume(event()); return; }
      reached.resolve();
      if (!signal.aborted) await new Promise((r) => signal.addEventListener("abort", r, { once: true }));
    },
  } });
  await h.command("ctx-status");
  await reached.promise;
  assert.deepEqual(resumes, [0, 1]);
  assert.equal(acks.length, 1);
  assert(h.footers.some((f) => f.includes("stale")));
});

test("Pi rescore confirms only a locally previewed current snapshot", async (t) => {
  const h = await setup(t, { respond(operation, params) {
    if (operation === "mc.rescore" && params.action === "preview") return { kind: "admission", value: { result: "completed", value: { snapshot_id: "snapshot-1" } } };
  } });
  await h.command("ctx-rescore", "confirm snapshot-1");
  assert.equal(h.requests.filter((r) => r.operation === "mc.rescore").length, 0);
  await h.command("ctx-rescore");
  await h.command("ctx-rescore", "confirm snapshot-1");
  assert.equal(h.requests.filter((r) => r.operation === "mc.rescore").length, 2);
});

test("Pi HTTP transport rejects correlation mismatches and preserves module refusal codes", async () => {
  const binding = { root: "/project", target };
  let code = "mismatch";
  const transport = moduleUiTransport({ origin: "http://127.0.0.1:1", token: "credential" }, { fetchImpl: async () =>
    code === "mismatch" ? new Response(JSON.stringify({ schema_version: "1", request_id: "wrong", command_id: null, response: {} })) :
      new Response(JSON.stringify({ error: { source: "module", code, message: "precise refusal", retryable: false } }), { status: 400 }),
  });
  await assert.rejects(transport.request(binding, "mc.read_status"), { code: "correlation_mismatch", source: "relay" });
  code = "MC/exact/new-code";
  await assert.rejects(transport.request(binding, "mc.read_status"), { code, source: "module", message: "precise refusal" });
});

test("Pi HTTP transport uses module binding request stream and ack endpoints", async (t) => {
  const seen = [];
  const server = createServer(async (req, res) => {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : null;
    seen.push({ url: req.url, headers: req.headers, body });
    res.setHeader("Content-Type", "application/json");
    if (req.url === "/bridge/v2/ui/binding") return res.end(JSON.stringify({ harness: "pi", project_root: "/project", target }));
    if (req.url === "/bridge/v2/ui/request") return res.end(JSON.stringify({ schema_version: "1", request_id: body.request.request_id,
      command_id: body.request.command_id, response: { kind: "capabilities", value: capabilities() } }));
    if (req.url === "/bridge/v2/ui/events") { res.setHeader("Content-Type", "application/x-ndjson");
      return res.end(JSON.stringify({ kind: "heartbeat" }) + "\n" + JSON.stringify(event()) + "\n"); }
    res.end(JSON.stringify({ acknowledged: body.event_id }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => { server.closeAllConnections(); server.close(resolve); }));
  const transport = moduleUiTransport({ origin: `http://127.0.0.1:${server.address().port}`, token: "private-pipe-token" });
  const binding = await transport.binding(target.session);
  assert.equal(binding.root, "/project");
  await transport.request(binding, "mc.ui_capabilities");
  const pushed = [];
  await transport.stream(target.session, 7, new AbortController().signal, async (value) => pushed.push(value));
  assert.equal(pushed.length, 2);
  assert.equal(seen.length, 3, "reading push bytes must not send an ack");
  await transport.ack(target.session, { event_id: "event-1", sequence: 1, outcome: "shown" });
  assert(seen.every((r) => r.headers.authorization === "Bearer private-pipe-token" && r.headers["x-thalamus-session"] === target.session));
  assert.equal(seen[2].headers["x-ui-after-sequence"], "7");
  assert.equal(seen[1].body.harness, "pi");
  assert.equal(seen[1].body.request.target.scope_epoch, 4);
  assert(!seen.some((r) => r.url.includes("token")));
});
