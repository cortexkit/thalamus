import assert from "node:assert/strict";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createBridge } from "../bridge.mjs";
import { createJournalOwner } from "../journal.mjs";
import { bindEntries, hostSnapshot, loadPinnedPiAdapter, magicContextLoader, piMagicContextLane, stepTransport } from "../magic-context.mjs";
import { bridgeTransport } from "../mc-relay.mjs";
import { SESSION, TOKEN, fakePi } from "./helpers.mjs";

// Magic Context's Pi lane in the extension, against a fake module (bridge and MC relay
// endpoints), a fake Pi with a journal shaped like Pi 1.3.0's SessionManager, and stand-in
// host-runner exports. Nothing here starts Magic Context or opens its store.

const binding = {
  enabled: true, session: SESSION, harness: "pi", serializer_profile: "pi", observation: "answer",
  project_root: "/scratch/project", host_runner: "/scratch/mc/host-runner.js", storage_dir: "/scratch/mc/store",
  config_path: "/scratch/mc/magic-context.jsonc", subc: { connection_file: "/scratch/mc/subc.json" },
};

// A journal with Pi's tree semantics: entries link to a parent, the leaf is the selected entry,
// `getBranch()` walks root to leaf and appends become children of the leaf.
export function fakeJournal(sessionId = SESSION) {
  const entries = [];
  let leaf = null;
  let counter = 0;
  const append = (entry) => {
    const id = `e${String(++counter).padStart(7, "0")}`;
    entries.push({ ...entry, id, parentId: leaf });
    leaf = id;
    return id;
  };
  return {
    entries,
    getSessionId: () => sessionId,
    getLeafId: () => leaf,
    getBranch(from = leaf) {
      const byId = new Map(entries.map((entry) => [entry.id, entry]));
      const path = [];
      for (let current = byId.get(from); current; current = byId.get(current.parentId)) path.unshift(current);
      return path;
    },
    appendMessage: (message) => append({ type: "message", timestamp: "2026-01-01T00:00:00.000Z", message }),
    appendCustomMessage: (customType, content, display, details) =>
      append({ type: "custom_message", customType, content, display, details, timestamp: "2026-01-01T00:00:01.000Z" }),
    appendCompaction(summary, firstKeptEntryId, tokensBefore, details, fromHook) {
      return append({ type: "compaction", summary, firstKeptEntryId, tokensBefore, details, fromHook });
    },
    branch(id) { leaf = id; },
  };
}

const user = (text) => ({ role: "user", content: [{ type: "text", text }], timestamp: 1 });
const assistant = (text, stopReason = "stop") => ({
  role: "assistant", content: [{ type: "text", text }], api: "openai-completions", provider: "probe", model: "probe",
  usage: { input: 10, output: 2, cacheRead: 0, cacheWrite: 0, totalTokens: 12 }, stopReason, timestamp: 2,
});
const MODEL = { provider: "probe", api: "openai-completions", id: "probe", contextWindow: 32_768, maxTokens: 1_024 };
const TOOLS = [{ name: "read", description: "Read a file", parameters: { type: "object", properties: { path: { type: "string" } } }, sourceInfo: { path: "/builtin" } }];

// The conversation messages Pi's `context` event would carry for this journal's branch.
function contextMessages(journal) {
  return journal.getBranch().flatMap((entry) => {
    if (entry.type === "message") return entry.message.role === "system" ? [] : [structuredClone(entry.message)];
    if (entry.type === "custom_message") {
      return [{ role: "custom", customType: entry.customType, content: entry.content, display: entry.display, details: entry.details, timestamp: entry.timestamp }];
    }
    return [];
  });
}

async function readBody(request) {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  return Buffer.concat(chunks);
}

// The harness module's bridge for one Magic Context launch: admission hands out `binding`,
// readiness is allowed, hooks are allowed, and `/bridge/v2/mc/*` calls go to `mc`, which plays
// the module's relay to Magic Context.
async function fakeModule(t, mc, { magicContext = binding } = {}) {
  const calls = [];
  const server = createServer((request, response) => {
    void (async () => {
      const body = await readBody(request);
      const call = { path: request.url, headers: request.headers, body };
      calls.push(call);
      if (request.url.startsWith("/bridge/v2/mc/")) return mc(call, response);
      const value = JSON.parse(body.toString("utf8"));
      call.json = value;
      let reply = { decision: "allow" };
      if (request.url === "/bridge/v2/admit") reply = { decision: "prepare", magic_context: { ...magicContext, session: value.session_id } };
      if (request.url === "/bridge/v2/observe") reply = { accepted: true };
      response.writeHead(200, { "Content-Type": "application/json" });
      response.end(JSON.stringify({ protocol_version: 2, request_id: value.request_id, ...reply }));
    })().catch((error) => {
      if (!response.headersSent) response.writeHead(500);
      response.end(String(error?.message));
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  assert.notEqual(server.address().port, 9999, "never the operator's reserved port");
  t.after(() => { server.close(); server.closeAllConnections(); });
  const settings = { origin: `http://127.0.0.1:${server.address().port}`, token: TOKEN, version: "1.3.0" };
  return {
    calls, settings,
    mcCalls: () => calls.filter((call) => call.path.startsWith("/bridge/v2/mc/")),
    paths: (path) => calls.filter((call) => call.path === path),
  };
}

function answer(response, body, source = "answer") {
  response.writeHead(200, { "content-type": "application/octet-stream", "x-thalamus-mc-source": source });
  response.end(body);
}

function relayRefusal(response, code) {
  response.writeHead(200, { "content-type": "application/json" });
  response.end(JSON.stringify({ source: "relay", code }));
}

const waitFor = async (predicate, what) => {
  const deadline = Date.now() + 2_000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};

// A stand-in for `@cortexkit/pi-magic-context/host-runner`. Like Magic Context's adapter it
// opens a direct ck-mc connection when no transport is injected, which here throws instead.
// Its pass sends one relay call carrying the bound entry IDs and puts the answer bytes, as MC's
// memory, at the head of the view. `globalThis.piMcStub` holds the test's controls and records.
const STUB = `
export async function createPiBridgeAdapter(options) {
  const stub = globalThis.piMcStub;
  stub.options = options;
  if (!options.transport) throw new Error("direct ck-mc connection attempted");
  stub.created++;
  return {
    async run(input) {
      stub.runs.push(input);
      const branch = options.reloadSession(input.sessionId).readBranchEntries().map((entry) => entry.id);
      const reply = await options.transport.request("memory.recall",
        new TextEncoder().encode(JSON.stringify({ ids: input.messages.map((m) => m.id), branch })),
        { deadlineMs: Date.now() + stub.deadline });
      const memory = new TextDecoder().decode(reply);
      // Work Magic Context does after its last relay reply, such as committing the view.
      await stub.gate?.();
      stub.results++;
      return { kind: "ordinary", receipt: { request_id: "request-" + stub.results },
        messages: [{ message: { role: "user", content: [{ type: "text", text: memory }], timestamp: 0 } }, ...input.messages] };
    },
    isFallbackAdmissible(id, inputs) {
      stub.fallbacks.push({ id, inputs });
      return stub.fallback;
    },
    completeRequest(id, requestId, response) { stub.completions.push({ id, requestId, response }); },
    receipt() { return null; },
    async dispose() { stub.disposed++; },
  };
}
`;

async function stubRunner(t) {
  const root = await mkdtemp(join(tmpdir(), "thalamus-pi-mc-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, "host-runner.mjs");
  await writeFile(file, STUB);
  globalThis.piMcStub = { runs: [], fallbacks: [], completions: [], results: 0, created: 0, disposed: 0, deadline: 2_000, fallback: { admissible: false, reason: "covered_range_changed" } };
  return { file, stub: globalThis.piMcStub };
}

// The whole extension lane: the real bridge and loader, the stand-in adapter, a fake module
// and a fake Pi whose journal already holds the step's user message.
async function lane(t, mc, { journal = fakeJournal() } = {}) {
  const { file, stub } = await stubRunner(t);
  const module = await fakeModule(t, mc, { magicContext: { ...binding, host_runner: file } });
  const reports = [];
  const pi = fakePi({ sessionManager: journal, model: MODEL, tools: TOOLS });
  const bridge = createBridge({
    settings: module.settings, magicContextOwnsHistory: true, report: (entry) => reports.push(entry),
    loadMagicContext: magicContextLoader({ settings: module.settings, pi: pi.api }),
  });
  bridge.register(pi.api);
  // Shutting the session down disposes the lane and frees its journal owner for the next test.
  t.after(async () => {
    await pi.emit("session_shutdown", { reason: "quit" });
    await bridge.idle();
    await waitFor(() => stub.disposed === stub.created, "the lane's disposal");
    await new Promise(setImmediate);
  });
  if (!journal.entries.length) journal.appendMessage(user("Bridged question."));
  return { module, pi, bridge, stub, journal, reports, step: () => pi.step(contextMessages(journal)) };
}

const refusalReasons = (reports) => reports.filter((r) => r.code === "THALAMUS_MODEL_SEND_REFUSED").map((r) => r.reason);

test("Magic Context's memory reaches the provider through the module relay with every byte unchanged", async (t) => {
  const memory = Buffer.from("MEMORY \u00e9\r\n\u2028 from MC", "utf8");
  const { module, pi, stub, journal, step } = await lane(t, (call, response) => answer(response, memory));
  const outcome = await step();
  assert.equal(outcome.sent, true);
  assert.deepEqual(outcome.payload.messages[0].content[0].text, memory.toString("utf8"));
  assert.deepEqual(outcome.payload.messages.slice(1), contextMessages(journal));
  const [call] = module.mcCalls();
  assert.equal(module.mcCalls().length, 1);
  assert.equal(call.path, "/bridge/v2/mc/request");
  assert.equal(call.headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(call.headers["x-thalamus-session"], SESSION);
  const [entry] = journal.entries;
  assert.deepEqual(JSON.parse(call.body.toString("utf8")), { ids: [entry.id], branch: [entry.id] });
  assert.deepEqual(stub.runs[0].messages, [entry], "the pass did not get the real journal entry");
  assert.deepEqual(stub.runs[0].host, {
    model: { provider: "probe", id: "probe", api: "openai-completions" }, contextWindow: 32_768 - 1_024, system: "SYSTEM",
    tools: [{ name: "read", description: "Read a file", parameters: TOOLS[0].parameters }],
  });
  assert.equal(pi.providerRequests.length, 1);
});

test("the Pi relay copy is byte-identical to the OpenCode plugin's", () => {
  const here = readFileSync(fileURLToPath(new URL("../mc-relay.mjs", import.meta.url)));
  const there = readFileSync(fileURLToPath(new URL("../../../opencode-plugin/thalamus/mc-relay.mjs", import.meta.url)));
  assert.ok(here.equals(there), "pi-extension/thalamus/mc-relay.mjs drifted from the OpenCode plugin's relay");
});

test("the relay transport returns non-UTF-8 reply bytes untouched", async (t) => {
  const raw = Buffer.from([255, 0, 123, 32, 125, 13, 10]);
  const module = await fakeModule(t, (call, response) => answer(response, call.body));
  const transport = bridgeTransport(module.settings, binding);
  const deadlineMs = Date.now() + 2_000;
  assert.deepEqual(Buffer.from(await transport.request("opaque", raw, { deadlineMs })), raw);
  assert.equal(module.mcCalls()[0].headers["x-thalamus-deadline-ms"], String(deadlineMs));
  assert.equal(module.mcCalls()[0].headers["x-thalamus-project-root"], binding.project_root);
});

test("a stopped Magic Context gives relay_unavailable and the step is aborted without a fallback send", async (t) => {
  const { pi, stub, reports, step } = await lane(t, (_call, response) => relayRefusal(response, "relay_unavailable"));
  // Magic Context would admit the raw history if it were asked; a relay failure must not ask.
  stub.fallback = { admissible: true, view: [{ message: user("UNMANAGED FALLBACK") }] };
  const outcome = await step();
  assert.equal(outcome.sent, false, "a relay failure was sent to the provider");
  assert.equal(pi.providerRequests.length, 0, "a relay failure reached the provider");
  assert.equal(stub.fallbacks.length, 0, "a relay failure asked Magic Context for a fallback");
  assert.deepEqual(refusalReasons(reports), ["relay_unavailable"]);
  assert.deepEqual(pi.aborts, ["context"]);
});

test("Magic Context's own pass failure sends only a fallback Magic Context admits", async (t) => {
  const { pi, stub, step } = await lane(t, (_call, response) => answer(response, Buffer.from('{"code":"pass_failed"}'), "module"));
  assert.equal((await step()).sent, false, "a refused fallback reached the provider");
  assert.equal(stub.fallbacks.length, 1);
  assert.equal(stub.fallbacks[0].inputs.model, "probe/probe");
  assert.equal(stub.fallbacks[0].inputs.contextWindow, 32_768 - 1_024);
  assert.match(stub.fallbacks[0].inputs.envelope, /^[0-9a-f]{64}$/);
  stub.fallback = { admissible: true, view: [{ message: user("ADMITTED FALLBACK") }] };
  const outcome = await step();
  assert.equal(outcome.sent, true);
  assert.deepEqual(outcome.payload.messages, [user("ADMITTED FALLBACK")]);
  assert.equal(pi.providerRequests.length, 1);
});

test("a relay deadline fails the step by name and its late reply is never applied", async (t) => {
  let release;
  const { pi, stub, reports, step, module } = await lane(t, (call, response) => {
    if (call.path.endsWith("/cancel")) return response.end("{}");
    release = () => answer(response, Buffer.from("LATE MEMORY"));
  });
  stub.deadline = 80;
  const outcome = await step();
  assert.equal(outcome.sent, false);
  assert.deepEqual(refusalReasons(reports), ["deadline"]);
  await waitFor(() => module.paths("/bridge/v2/mc/cancel").length === 1, "the relay cancel");
  release();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(stub.results, 0, "the late reply was applied");
  assert.equal(pi.providerRequests.length, 0);
});

test("aborting Pi's step cancels the relay call by name with no result applied", async (t) => {
  const { pi, stub, reports, step, module } = await lane(t, (call, response) => {
    if (call.path.endsWith("/cancel")) return response.end("{}");
  });
  const pending = step();
  await waitFor(() => module.paths("/bridge/v2/mc/request").length === 1, "the relay request");
  pi.abortStep();
  const outcome = await pending;
  assert.equal(outcome.sent, false);
  await waitFor(() => module.paths("/bridge/v2/mc/cancel").length === 1, "the relay cancel");
  const [request] = module.paths("/bridge/v2/mc/request");
  const [cancel] = module.paths("/bridge/v2/mc/cancel");
  assert.equal(cancel.headers["x-thalamus-request-id"], request.headers["x-thalamus-request-id"]);
  assert.deepEqual(refusalReasons(reports), ["aborted"]);
  assert.equal(stub.results, 0);
  assert.equal(pi.providerRequests.length, 0);
});

test("a pass that settles after Pi aborted the step publishes no receipt", async (t) => {
  let entered = false;
  const { pi, stub, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  stub.gate = () => { entered = true; return new Promise((resolve) => setTimeout(resolve, 50)); };
  const pending = step();
  await waitFor(() => entered, "the pass to reach its last stage");
  pi.abortStep();
  assert.equal((await pending).sent, false);
  await waitFor(() => stub.results === 1, "the late pass");
  await pi.emit("message_end", { message: assistant("answer after the abort") });
  assert.deepEqual(stub.completions, [], "a pass that finished after the abort completed a request");
  assert.equal(pi.providerRequests.length, 0);
});

test("only a cleanly finished assistant response completes the step's request", async (t) => {
  const { pi, stub, journal, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  assert.equal((await step()).sent, true);
  await pi.emit("message_end", { message: user("a user message is not a response") });
  await pi.emit("message_end", { message: assistant("first", "toolUse") });
  await pi.emit("message_end", { message: assistant("no step published this one") });
  assert.deepEqual(stub.completions, [{ id: SESSION, requestId: "request-1", response: { status: 200, cleanEnd: true } }]);
  for (const stopReason of ["error", "aborted"]) {
    journal.appendMessage(assistant("first", "toolUse"));
    journal.appendMessage(user(`again after ${stopReason}`));
    assert.equal((await step()).sent, true);
    await pi.emit("message_end", { message: assistant("failed", stopReason) });
  }
  assert.equal(stub.completions.length, 1, "a failed or aborted response was recorded as delivered");
});

test("the adapter gets the module relay and the journal owner, never a direct ck-mc connection or migration", async (t) => {
  const { file, stub } = await stubRunner(t);
  const module = await fakeModule(t, (_call, response) => relayRefusal(response, "relay_unavailable"));
  const journal = createJournalOwner("loader-session");
  t.after(() => journal.release());
  const adapter = await loadPinnedPiAdapter({ ...binding, host_runner: file }, { settings: module.settings, journal });
  assert.deepEqual(Object.keys(stub.options).sort(), ["configPath", "connectionFile", "projectRoot", "reloadSession", "storageDir", "transport"]);
  assert.equal(stub.options.allowMigration, undefined);
  assert.equal(stub.options.projectRoot, binding.project_root);
  assert.equal(stub.options.storageDir, binding.storage_dir);
  assert.equal(stub.options.configPath, binding.config_path);
  const sm = fakeJournal("loader-session");
  sm.appendMessage(user("owned"));
  journal.attach(sm);
  assert.deepEqual(stub.options.reloadSession("loader-session").readBranchEntries(), sm.getBranch());
  await assert.rejects(adapter.run({ sessionId: "loader-session", messages: [], host: {} }), { source: "relay", code: "relay_unavailable" });
  assert.equal(module.mcCalls().length, 1, "the adapter's call did not go to the module relay");
  await adapter.dispose();
});

test("the loader refuses a binding it cannot pin and an adapter missing a seam", async (t) => {
  const journal = createJournalOwner("refused-session");
  t.after(() => journal.release());
  const settings = { origin: "http://127.0.0.1:1", token: TOKEN };
  for (const [bad, code] of [
    [{ ...binding, host_runner: "relative/host-runner.js" }, "magic_context_invalid_path"],
    [{ ...binding, storage_dir: undefined }, "magic_context_invalid_path"],
    [{ ...binding, subc: {} }, "magic_context_invalid_path"],
    [{ ...binding, host_runner: "/scratch/mc/index.js" }, "magic_context_invalid_export"],
  ]) {
    await assert.rejects(loadPinnedPiAdapter(bad, { settings, journal, load: () => assert.fail("imported") }), { code });
  }
  await assert.rejects(loadPinnedPiAdapter(binding, { settings, journal, load: async () => ({ createBridgeAdapter() {} }) }), { code: "magic_context_adapter_seams_unavailable" });
  let disposed = 0;
  const partial = { run() {}, isFallbackAdmissible() {}, receipt() {}, dispose() { disposed++; } };
  await assert.rejects(loadPinnedPiAdapter(binding, { settings, journal, load: async () => ({ createPiBridgeAdapter: async () => partial }) }), { code: "magic_context_invalid_adapter" });
  assert.equal(disposed, 1, "a refused adapter was not disposed");
});

test("a reload reads the /tree-selected branch, not the journal's newest entry", () => {
  const sm = fakeJournal("tree-session");
  const root = sm.appendMessage(user("root"));
  const kept = sm.appendMessage(assistant("kept branch"));
  sm.branch(root);
  sm.appendMessage(assistant("abandoned branch, written last"));
  sm.branch(kept);
  const owner = createJournalOwner("tree-session");
  try {
    owner.attach(sm);
    const snapshot = owner.reload("tree-session");
    assert.deepEqual(snapshot.readBranchEntries().map((entry) => entry.id), [root, kept]);
    const id = snapshot.appendCompaction("summary", kept, 100);
    assert.equal(sm.entries.at(-1).parentId, kept, "the compaction was not appended to the selected branch");
    assert.equal(sm.getLeafId(), id);
    assert.throws(() => owner.reload("other-session"), { code: "journal_session_mismatch" });
  } finally {
    owner.release();
  }
});

test("a stale journal snapshot is refused for append", () => {
  const sm = fakeJournal("stale-session");
  const first = sm.appendMessage(user("first"));
  const owner = createJournalOwner("stale-session");
  try {
    owner.attach(sm);
    const stale = owner.reload("stale-session");
    sm.appendMessage(assistant("written after the snapshot"));
    const before = sm.entries.length;
    assert.throws(() => stale.appendCompaction("summary", first, 100), { code: "journal_snapshot_stale" },
      "a stale snapshot was accepted for append");
    assert.equal(sm.entries.length, before, "a stale snapshot wrote to the journal");
    const fresh = owner.reload("stale-session");
    fresh.appendCompaction("summary", first, 100);
    assert.throws(() => fresh.appendCompaction("summary", first, 100), { code: "journal_snapshot_used" });
    assert.equal(sm.entries.length, before + 1);
  } finally {
    owner.release();
  }
});

test("a second appender for a bridged session is refused", async (t) => {
  const owner = createJournalOwner(SESSION);
  assert.throws(() => createJournalOwner(SESSION), { code: "journal_owner_taken" },
    "a second journal owner was created for a bridged session");
  // The extension's lane loader takes the same owner, so a second lane for the session fails
  // before any adapter is constructed.
  const { file, stub } = await stubRunner(t);
  const loader = magicContextLoader({ settings: { origin: "http://127.0.0.1:1", token: TOKEN }, pi: fakePi().api });
  await assert.rejects(loader({ ...binding, host_runner: file }), { code: "journal_owner_taken" });
  assert.equal(stub.options, undefined, "a second adapter was constructed for the session");
  owner.release();
  const lane = await loader({ ...binding, host_runner: file });
  await lane.dispose();
  createJournalOwner(SESSION).release();
  // Pi's own compaction is the host's appender; with Magic Context owning history it is cancelled.
  const pi = fakePi();
  createBridge({ settings: undefined, magicContextOwnsHistory: true }).register(pi.api);
  assert.deepEqual(await pi.compact(), { cancelled: true });
});

test("context messages bind to their real journal entries or the step is refused", () => {
  const sm = fakeJournal();
  sm.appendMessage({ role: "system", content: "hidden from the context event", timestamp: 0 });
  const question = sm.appendMessage(user("question"));
  sm.appendCustomMessage("thalamus-notice", "NOTICE", false, { delivery_id: "d1" });
  sm.entries.push({ type: "label", id: "label01", parentId: sm.getLeafId(), label: "x" });
  sm.branch("label01");
  const messages = contextMessages(sm);
  // A steered notice keeps its sender's numeric timestamp in the event; it still binds.
  messages[1].timestamp = 1_767_225_601_000;
  const entries = bindEntries(sm, messages);
  assert.deepEqual(entries.map((entry) => entry.id), [question, sm.entries[2].id]);
  assert.equal(entries[1].type, "custom_message");
  assert.deepEqual(entries[1].message, messages[1]);
  for (const changed of [
    messages.slice(1),
    [...messages, user("not in the journal")],
    [{ ...messages[0], content: [{ type: "text", text: "edited" }] }, messages[1]],
    [messages[0], { ...messages[1], customType: "other" }],
    [messages[0], { ...messages[1], details: { delivery_id: "d2" } }],
  ]) {
    assert.throws(() => bindEntries(sm, changed), { code: "magic_context_unbound_message" });
  }
  sm.appendCompaction("summary", question, 10);
  assert.throws(() => bindEntries(sm, contextMessages(sm)), { code: "magic_context_journal_unsupported" });
});

test("the host snapshot names the model, usable window, system bytes and full active tool definitions", () => {
  const pi = fakePi({ tools: [...TOOLS, { name: "inactive", description: "x", parameters: {} }] });
  pi.api.getActiveTools = () => ["read"];
  const ctx = { model: MODEL, getSystemPrompt: () => "SYSTEM \u00e9" };
  assert.deepEqual(hostSnapshot(ctx, pi.api), {
    model: { provider: "probe", id: "probe", api: "openai-completions" }, contextWindow: 31_744, system: "SYSTEM \u00e9",
    tools: [{ name: "read", description: "Read a file", parameters: TOOLS[0].parameters }],
  });
  for (const model of [undefined, { ...MODEL, maxTokens: MODEL.contextWindow }, { ...MODEL, contextWindow: 1.5 }, { ...MODEL, id: "" }]) {
    assert.throws(() => hostSnapshot({ ...ctx, model }, pi.api), { code: "magic_context_host_facts_unavailable" });
  }
  pi.api.getActiveTools = () => ["missing"];
  assert.throws(() => hostSnapshot(ctx, pi.api), { code: "magic_context_host_facts_unavailable" });
});

test("a step aborted by Pi cancels the in-flight relay call through the step transport", async () => {
  const seen = [];
  const inner = { request: async (_method, _body, options) => { seen.push(options.signal); return new Uint8Array(); } };
  const step = new AbortController();
  const transport = stepTransport(inner, () => step.signal);
  const own = new AbortController();
  await transport.request("m", new Uint8Array(), { deadlineMs: Date.now() + 1_000, signal: own.signal });
  await transport.request("m", new Uint8Array(), { deadlineMs: Date.now() + 1_000 });
  assert.equal(seen[1], step.signal);
  step.abort();
  assert.equal(seen[0].aborted, true, "Pi's abort did not reach a call that also carried Magic Context's signal");
  const idle = stepTransport(inner, () => undefined);
  await idle.request("m", new Uint8Array(), { deadlineMs: Date.now() + 1_000, signal: own.signal });
  assert.equal(seen[2], own.signal);
});

test("the lane refuses a second pass while one is in flight", async () => {
  let open;
  const adapter = {
    run: () => new Promise((resolve) => { open = resolve; }), isFallbackAdmissible: () => ({ admissible: false }),
    completeRequest() {}, receipt() {}, async dispose() {},
  };
  const owner = createJournalOwner("busy-session");
  const sm = fakeJournal("busy-session");
  sm.appendMessage(user("q"));
  const ctx = { sessionManager: sm, model: MODEL, getSystemPrompt: () => "S" };
  const lane = piMagicContextLane(adapter, owner, { pi: fakePi().api });
  const first = lane.transform({ session: "busy-session", messages: contextMessages(sm), ctx });
  await assert.rejects(lane.transform({ session: "busy-session", messages: contextMessages(sm), ctx }), { code: "magic_context_step_in_flight" });
  open({ kind: "ordinary", messages: [sm.getBranch()[0]], receipt: { request_id: "r" } });
  assert.deepEqual((await first).messages, [user("q")]);
  await lane.dispose();
  createJournalOwner("busy-session").release();
});
