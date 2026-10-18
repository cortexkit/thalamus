import assert from "node:assert/strict";
import { once } from "node:events";
import { createHash } from "node:crypto";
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
import { providerResponseFact, providerUsage } from "../mc-host-facts.mjs";
import { advanceMarker, completeMaterial } from "../mc-marker.mjs";
import { requestMaterial } from "../mc-material.mjs";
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
import { createHash } from "node:crypto";
const digest = (text) => createHash("sha256").update(text).digest("hex");
export async function createPiBridgeAdapter(options) {
  const stub = globalThis.piMcStub;
  stub.options = options;
  if (!options.transport) throw new Error("direct ck-mc connection attempted");
  stub.created++;
  return {
    async systemPrompt(input) {
      stub.prepares.push(input);
      await stub.prepareGate?.();
      if (stub.prepareError) throw stub.prepareError;
      if (input.systemPromptOptions?.sections) input.systemPromptOptions.sections.magic_context = "## Magic Context\\nManaged guidance.";
      const systemPrompt = input.renderSystemPrompt ? input.renderSystemPrompt() :
        input.systemPrompt.includes("## Magic Context") ? input.systemPrompt : input.systemPrompt + "\\n\\n## Magic Context\\nManaged guidance.";
      stub.prepared = systemPrompt;
      stub.hostPrompt = input.systemPrompt;
      return { systemPrompt, force: !input.systemPromptOptions?.sections, skipped: false };
    },
    async checkSystemPrompt(input) {
      stub.checks.push(input);
      await stub.checkGate?.();
      if (stub.checkError) throw stub.checkError;
      const blocks = input.systemBlocks;
      const exact = blocks.filter((text) => text === stub.prepared).length;
      const alongside = blocks.filter((text) => text !== stub.prepared);
      const marker = (text) => text.includes("## Magic Context") || text.includes("<magic_context>");
      const reason = stub.prepared === undefined ? "system_prompt_not_prepared" :
        exact > 1 || (exact === 1 && alongside.some((text) => text.includes(stub.prepared) || marker(text))) ? "system_prompt_duplicated" :
          exact === 1 && alongside.some((text) => stub.hostPrompt && text.includes(stub.hostPrompt)) ? "system_prompt_unmanaged_alongside" :
            exact === 1 ? undefined : blocks.some((text) => text.includes(stub.prepared) || marker(text) || (stub.hostPrompt && text.includes(stub.hostPrompt))) ? "system_prompt_modified" : "system_prompt_missing";
      const result = {
        managed: reason === undefined,
        reason,
        expectedDigest: stub.prepared === undefined ? undefined : digest(stub.prepared),
        blockDigests: blocks.map(digest),
      };
      return stub.checkResult ?? result;
    },
    clearSystemPrompt(id) { stub.clears.push(id); stub.prepared = undefined; },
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
    async onSessionDeleted(id) { stub.deletions.push(id); await stub.deleteGate?.(); if (stub.deleteError) throw stub.deleteError; },
    async dispose() { stub.disposed++; },
  };
}
`;

async function stubRunner(t) {
  const root = await mkdtemp(join(tmpdir(), "thalamus-pi-mc-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, "host-runner.mjs");
  await writeFile(file, STUB);
  globalThis.piMcStub = { prepares: [], checks: [], clears: [], runs: [], fallbacks: [], completions: [], deletions: [], results: 0, created: 0, disposed: 0, deadline: 2_000, fallback: { admissible: false, reason: "covered_range_changed" } };
  return { file, stub: globalThis.piMcStub };
}

// The whole extension lane: the real bridge and loader, the stand-in adapter, a fake module
// and a fake Pi whose journal already holds the step's user message.
async function lane(t, mc, { journal = fakeJournal() } = {}) {
  const { file, stub } = await stubRunner(t);
  const module = await fakeModule(t, mc, { magicContext: { ...binding, host_runner: file } });
  const reports = [];
  const pi = fakePi({ sessionManager: journal, model: MODEL, tools: TOOLS, sendSystem: true });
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
  return { module, pi, bridge, stub, journal, reports, step: (options) => pi.step(contextMessages(journal), options) };
}

const refusalReasons = (reports) => reports.filter((r) => r.code === "THALAMUS_MODEL_SEND_REFUSED").map((r) => r.reason);
const digestSystemText = (text) => createHash("sha256").update(text).digest("hex");

function checkOnlyLane(checkSystemPrompt) {
  return piMagicContextLane({
    systemPrompt: async () => ({}), checkSystemPrompt, clearSystemPrompt() {},
    run: async () => ({}), isFallbackAdmissible: () => ({ admissible: false }),
    completeRequest: async () => {}, receipt: () => undefined,
    onSessionDeleted: async () => {}, dispose: async () => {},
  }, { release() {} }, { pi: {} });
}

test("first-turn guidance uses the live Pi sections getter without force-returning", async (t) => {
  const { stub, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  const options = { cwd: "/project", sections: { identity: "Pi session." } };
  const event = { systemPromptOptions: options, get systemPrompt() {
    return Object.entries(options.sections).map(([key, value]) => `<${key}>\n${value}\n</${key}>`).join("\n");
  } };
  const result = await step({ promptEvent: event });
  assert.equal(result.sent, true);
  assert.equal(stub.prepares.length, 1);
  assert.equal(stub.prepares[0].systemPromptOptions, options, "the live options must not be serialized");
  assert.equal(result.payload.messages[0].content, event.systemPrompt);
  assert.match(result.payload.messages[0].content, /<magic_context>\n## Magic Context/);
  assert.deepEqual(stub.checks[0].systemBlocks, [result.payload.messages[0].content]);
  assert.equal(stub.completions.length, 0, "first-turn preparation needs no delivery receipt");
});

test("ordinary turns and tool-loop steps check each provider request", async (t) => {
  const { pi, stub, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  assert.equal((await step()).sent, true);
  assert.equal((await step({ prepare: false })).sent, true, "a tool-loop step shares its agent run's preparation");
  await pi.emit("agent_settled");
  assert.equal((await step()).sent, true);
  assert.equal(stub.prepares.length, 2);
  assert.equal(stub.checks.length, 3);
  assert.equal(pi.providerRequests[0].messages[0].content, "SYSTEM\n\n## Magic Context\nManaged guidance.", "the forced prompt was not installed");
});

test("failed preparation cannot reuse a previous run's managed system", async (t) => {
  const { pi, stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  assert.equal((await step()).sent, true);
  stub.prepareError = Object.assign(new Error("PRIVATE prompt"), { code: "private_error" });
  assert.equal((await step()).sent, false);
  // Pi can continue after a swallowed hook error; even those paths must hit the dispatch fence.
  assert.equal((await step({ prepare: false })).sent, false);
  assert.equal(pi.providerRequests.length, 1);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_prepare_failed", "system_prompt_not_prepared"]);
  assert.equal(stub.fallbacks.length, 0, "prompt failures have no raw-history fallback");
});

test("the final provider system bytes are checked after a later byte change", async (t) => {
  const { pi, stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  const changed = "SYSTEM\n\n## Magic Context\nManaged guidance. ";
  assert.equal((await step({ laterSystem: changed })).sent, false);
  assert.deepEqual(stub.checks, [{ sessionId: SESSION, systemBlocks: [changed] }]);
  assert.equal(pi.providerRequests.length, 0);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_modified"]);
});

test("MC system_prompt_modified is always refused", async (t) => {
  const { stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  stub.checkResult = { managed: false, reason: "system_prompt_modified" };
  assert.equal((await step()).sent, false);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_modified"]);
});

for (const reason of [
  "system_prompt_missing",
  "system_prompt_modified",
  "system_prompt_duplicated",
  "system_prompt_unmanaged_alongside",
]) {
  test(`MC ${reason} refuses the provider send with a fixed diagnostic`, async (t) => {
    const { pi, stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
    stub.checkResult = { managed: false, reason };
    assert.equal((await step()).sent, false);
    assert.equal(pi.providerRequests.length, 0);
    assert.deepEqual(pi.aborts, ["before_provider_request"]);
    assert.deepEqual(refusalReasons(reports), [reason]);
    assert.ok(!JSON.stringify(reports).includes(stub.prepared), "diagnostics must not log prompt text");
  });
}

test("MC managed:false without a reason is never success", async (t) => {
  const { pi, stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  stub.checkResult = { managed: false };
  assert.equal((await step()).sent, false);
  assert.equal(pi.providerRequests.length, 0);
  assert.deepEqual(pi.aborts, ["before_provider_request"]);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_not_prepared"]);
  assert.ok(!JSON.stringify(reports).includes(stub.prepared), "diagnostics must not log prompt text");
});

test("MC refusing or failing the system check aborts with fixed reasons", async (t) => {
  const { stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  stub.checkResult = { managed: false, reason: "system_prompt_not_prepared" };
  assert.equal((await step()).sent, false);
  stub.checkError = new Error("PRIVATE context");
  assert.equal((await step()).sent, false);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_not_prepared", "system_prompt_check_failed"]);
});

test("system preparation and final checking reuse the bridge deadline", async (t) => {
  const { stub, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  let release;
  stub.prepareGate = () => new Promise((resolve) => { release = resolve; });
  assert.equal((await step()).sent, false);
  release();
  stub.prepareGate = undefined;
  stub.checkGate = () => new Promise((resolve) => { release = resolve; });
  assert.equal((await step()).sent, false);
  release();
  assert.deepEqual(refusalReasons(reports), ["deadline", "deadline"]);
});

test("an MC-off session keeps its prompt and provider body unchanged", async (t) => {
  const { fakeModule: offModule, settingsFor } = await import("./helpers.mjs");
  const off = await offModule();
  t.after(() => off.close());
  const pi = fakePi({ sendSystem: true, systemPrompt: "Unmanaged Pi base." });
  const bridge = createBridge({ settings: settingsFor(off.url), loadMagicContext: () => { throw new Error("must not load"); } });
  bridge.register(pi.api);
  const result = await pi.step();
  assert.equal(result.sent, true);
  assert.equal(result.payload.messages[0].content, "Unmanaged Pi base.");
  assert.deepEqual(pi.aborts, []);
});

test("only a confirmed session switch clears the outgoing MC prompt", async (t) => {
  const { pi, stub, journal, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  await pi.emit("session_start");
  assert.equal((await step()).sent, true);
  await pi.emit("session_before_switch");
  assert.deepEqual(stub.clears, [], "a canceled switch preserves the outgoing state");
  journal.getSessionId = () => "incoming-session";
  await pi.emit("session_switch");
  assert.deepEqual(stub.clears, [SESSION]);
  journal.getSessionId = () => SESSION;
});

test("missing preparation and stale preparation after agent_settled refuse dispatch", async (t) => {
  const { pi, reports, step } = await lane(t, (_call, response) => answer(response, Buffer.from("MEMORY")));
  assert.equal((await step({ prepare: false })).sent, false);
  assert.equal((await step()).sent, true);
  await pi.emit("agent_settled");
  assert.equal((await step({ prepare: false })).sent, false);
  assert.deepEqual(refusalReasons(reports), ["system_prompt_not_prepared", "system_prompt_not_prepared"]);
});

test("Magic Context's memory reaches the provider through the module relay with every byte unchanged", async (t) => {
  const memory = Buffer.from("MEMORY \u00e9\r\n\u2028 from MC", "utf8");
  const { module, pi, stub, journal, step } = await lane(t, (call, response) => answer(response, memory));
  const outcome = await step();
  assert.equal(outcome.sent, true);
  assert.deepEqual(outcome.payload.messages[1].content[0].text, memory.toString("utf8"));
  assert.deepEqual(outcome.payload.messages.slice(2), contextMessages(journal));
  const [call] = module.mcCalls();
  assert.equal(module.mcCalls().length, 1);
  assert.equal(call.path, "/bridge/v2/mc/request");
  assert.equal(call.headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(call.headers["x-thalamus-session"], SESSION);
  const [entry] = journal.entries;
  assert.deepEqual(JSON.parse(call.body.toString("utf8")), { ids: [entry.id], branch: [entry.id] });
  assert.deepEqual(stub.runs[0].messages, [entry], "the pass did not get the real journal entry");
  assert.deepEqual(stub.runs[0].host, {
    model: { provider: "probe", id: "probe", api: "openai-completions" }, contextWindow: 32_768 - 1_024, system: stub.prepared,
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
  assert.deepEqual(outcome.payload.messages, [{ role: "system", content: stub.prepared }, user("ADMITTED FALLBACK")]);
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
  // Pi 1.3.0 projects a compaction as its summary message followed by the kept entries
  // (session-manager.js:200-229); the summary binds to the compaction entry itself.
  const compaction = sm.getLeafId();
  const summary = { role: "compactionSummary", summary: "summary", tokensBefore: 10, timestamp: 0 };
  const kept = contextMessages(sm);
  assert.deepEqual(bindEntries(sm, [summary, ...kept]).map((entry) => [entry.type, entry.id]),
    [["compaction", compaction], ["message", question], ["custom_message", sm.entries[2].id]]);
  assert.throws(() => bindEntries(sm, kept), { code: "magic_context_unbound_message" });
  assert.throws(() => bindEntries(sm, [{ ...summary, summary: "other" }, ...kept]), { code: "magic_context_unbound_message" });
  sm.entries.push({ type: "context_edit", id: "edit0001", parentId: sm.getLeafId(), targetId: question, replacement: null });
  sm.branch("edit0001");
  assert.throws(() => bindEntries(sm, [summary, ...kept]), { code: "magic_context_journal_unsupported" });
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
    systemPrompt() {}, checkSystemPrompt() {}, clearSystemPrompt() {},
    run: () => new Promise((resolve) => { open = resolve; }), isFallbackAdmissible: () => ({ admissible: false }),
    completeRequest() {}, receipt() {}, onSessionDeleted() {}, async dispose() {},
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

// ---------------------------------------------------------------------------------------------
// Host facts and the native marker, from Pi 1.3.0's own event shapes. The fixture was recorded
// from a real Pi 1.3.0 (`pi --mode print`) talking to probes/pi/mock_provider.py: for each
// model step it holds the `context` event and host state, the `before_provider_request` body
// (byte-identical to the body the provider received) and the assistant `message_end`.

const RECORDED = JSON.parse(readFileSync(fileURLToPath(new URL("./fixtures/pi-1.3.0-request.json", import.meta.url)), "utf8"));
const LINEAGE = "lineage-1";

// A journal holding the recorded branch verbatim, with the fake journal's tree semantics.
function recordedJournal(step, sessionId = SESSION) {
  const sm = fakeJournal(sessionId);
  for (const entry of structuredClone(step.context.branch)) sm.entries.push(entry);
  sm.branch(sm.entries.at(-1).id);
  return sm;
}

function recordedCtx(step, sm) {
  return { sessionManager: sm, model: step.context.model, getSystemPrompt: () => step.context.systemPrompt };
}

const recordedPi = (step) => ({ getActiveTools: () => step.context.activeTools, getAllTools: () => structuredClone(step.context.allTools) });

// A covering view Magic Context has durably applied, as its receipt records it.
const APPLIED = { last_applied: { compaction_id: "view-1", version: 2, range: { from: 0, to: 1 } }, coverage: { ordinal: 1, end_mid: "covered" } };

// An adapter standing in for Magic Context's Pi adapter with every method the lane uses. Its
// marker owner behaves like MC's (bridge-marker-pi.ts): it reloads the journal through the
// extension's owner and appends one compaction entry when asked.
function factsAdapter({ options, receipt = {}, cut } = {}) {
  const record = { runs: [], facts: [], usage: [], markers: [], completions: [] };
  let current;
  return {
    record,
    systemPrompt() {}, checkSystemPrompt() {}, clearSystemPrompt() {},
    async run(input) {
      record.runs.push(input);
      current = { lineage_id: LINEAGE, request_id: `request-${record.runs.length}`, delivery: "pending", ...receipt };
      return { kind: "ordinary", receipt: current, messages: input.messages };
    },
    isFallbackAdmissible: () => ({ admissible: false, reason: "covered_range_changed" }),
    completeRequest(id, requestId, response) { record.completions.push({ id, requestId, response }); current = { ...current, delivery: "clean" }; return current; },
    receipt: () => current,
    async recordHostFact(fact) { record.facts.push(structuredClone(fact)); return { accepted: true }; },
    recordProviderUsage(id, usage) { record.usage.push({ id, ...structuredClone(usage) }); },
    advanceNativeMarker(id, given, inputs) {
      record.markers.push({ id, receipt: structuredClone(given), inputs: structuredClone(inputs) });
      if (!cut) return { kind: "deferred", reason: "no-pending-target" };
      const snapshot = options.reloadSession(id);
      const compactionId = snapshot.appendCompaction(cut.summary, cut.firstKeptEntryId(snapshot.readBranchEntries()), cut.tokensBefore,
        { source: "magic-context", lastCompactedOrdinal: 1 }, true);
      return { kind: "applied", compactionId };
    },
    async onSessionDeleted() {},
    async dispose() {},
  };
}

// One recorded model step through the lane: the `context` pass, the module-allowed dispatch of
// the recorded body and the recorded assistant `message_end`.
async function recordedStep(lane, step, sm, { payload = step.before_provider_request.payload, message = step.message_end.message } = {}) {
  const view = await lane.transform({ session: SESSION, messages: structuredClone(step.context.messages), ctx: recordedCtx(step, sm) });
  lane.dispatched(SESSION, structuredClone(payload), recordedCtx(step, sm));
  await lane.drain();
  lane.complete(SESSION, structuredClone(message));
  await lane.drain();
  return view;
}

function recordedLane(t, step, adapterOptions) {
  const owner = createJournalOwner(SESSION);
  const adapter = factsAdapter({ ...adapterOptions, options: { reloadSession: (id) => owner.reload(id) } });
  const reports = [];
  const observedAt = step.message_end.message.timestamp + 1_000;
  const lane = piMagicContextLane(adapter, owner, { pi: recordedPi(step), report: (code) => reports.push(code), now: () => observedAt });
  t.after(() => lane.dispose());
  return { lane, adapter, reports, observedAt };
}

test("the request material is the recorded body's system strings and exactly the tools it sends", () => {
  const [step] = RECORDED.steps;
  const { payload } = step.before_provider_request;
  const material = requestMaterial("openai-completions", payload);
  assert.deepEqual(material.system, payload.messages.filter((m) => m.role === "system").map((m) => m.content));
  assert.deepEqual(material.tools, payload.tools.map(({ function: fn }) => ({ name: fn.name, description: fn.description, inputSchema: fn.parameters })));
  assert.deepEqual(material.unobserved_tools, [], "an unsent tool was named");
  // Pi registers eight tools and sends four (the active ones); the four it does not send are
  // named nowhere.
  const sent = payload.tools.map((tool) => tool.function.name);
  assert.deepEqual(sent, step.context.activeTools);
  const unsent = step.context.allTools.map((tool) => tool.name).filter((name) => !sent.includes(name));
  assert.deepEqual(unsent, ["powershell", "grep", "find", "ls"]);
  assert.ok(unsent.every((name) => !JSON.stringify(material).includes(`"${name}"`)), "a tool Pi does not send was named");
  assert.equal(requestMaterial("anthropic-messages", payload), undefined, "a body with no reader produced material");
  assert.equal(requestMaterial("openai-completions", { ...payload, tools: [{ type: "function" }] }), undefined);
});

test("Pi 1.3.0 provider payloads preserve their exact system strings", () => {
  // These request bodies mirror the provider parameters built by @earendil-works/pi-ai@1.3.0.
  // `system` contains separate strings, never a joined approximation of provider blocks.
  const cases = [
    {
      // Mirrors buildParams' request envelope and convertMessages' system/developer messages
      // (openai-completions.js:568-610, 913-925).
      api: "openai-completions",
      single: { model: "m", messages: [{ role: "system", content: "managed" }], stream: true },
      multiple: { model: "m", messages: [{ role: "system", content: "first" }, { role: "system", content: "second" }], stream: true },
      missing: { model: "m", messages: [{ role: "user", content: "hello" }], stream: true },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
    {
      // Mirrors the input array from buildParams and convertResponsesMessages
      // (openai-responses.js:239-263; openai-responses-shared.js:123-145).
      api: "openai-responses",
      single: { model: "m", input: [{ role: "developer", content: "managed" }], stream: true },
      multiple: { model: "m", input: [{ role: "developer", content: "first" }, { role: "system", content: "second" }], stream: true },
      missing: { model: "m", input: [{ role: "user", content: [{ type: "input_text", text: "hello" }] }], stream: true },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
    {
      // Mirrors Azure's input array and the shared system-message converter
      // (azure-openai-responses.js:133-153; openai-responses-shared.js:123-145).
      api: "azure-openai-responses",
      single: { model: "deployment", input: [{ role: "system", content: "managed" }], stream: true },
      multiple: { model: "deployment", input: [{ role: "system", content: "first" }, { role: "system", content: "second" }], stream: true },
      missing: { model: "deployment", input: [{ role: "user", content: [{ type: "input_text", text: "hello" }] }], stream: true },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
    {
      // Covers the initial `instructions` field and later input-item updates
      // (openai-codex-responses.js:374-400; openai-responses-shared.js:123-145).
      api: "openai-codex-responses",
      single: { model: "m", instructions: "managed", input: [{ role: "user", content: "hello" }], stream: true },
      multiple: { model: "m", instructions: "first", input: [{ role: "developer", content: "second" }], stream: true },
      missing: { model: "m", instructions: "You are a helpful assistant.", input: [{ role: "user", content: "hello" }], stream: true },
      expectedMultiple: ["first", "second"],
      expectedMissing: ["You are a helpful assistant."],
    },
    {
      // Covers OAuth's separate system blocks and later system-update messages
      // (anthropic-messages.js:893-900, 923-955, 1050-1086).
      api: "anthropic-messages",
      single: { model: "m", system: [{ type: "text", text: "managed" }], messages: [], stream: true },
      multiple: {
        model: "m",
        system: [{ type: "text", text: "Claude Code identity" }, { type: "text", text: "managed" }],
        messages: [{ role: "system", content: [{ type: "text", text: "later update" }, { type: "tool_addition", tool: {} }] }],
        stream: true,
      },
      missing: { model: "m", messages: [], stream: true },
      expectedMultiple: ["Claude Code identity", "managed", "later update"],
      expectedMissing: [],
    },
    {
      // bedrock-converse-stream.js:144-150, 706-716. Text order stays intact; cache points are not prompt text.
      api: "bedrock-converse-stream",
      single: { modelId: "m", system: [{ text: "managed" }], messages: [] },
      multiple: { modelId: "m", system: [{ text: "first" }, { cachePoint: { type: "default" } }, { text: "second" }], messages: [] },
      missing: { modelId: "m", system: undefined, messages: [] },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
    {
      // google-generative-ai.js:285-335. Pi passes a scalar `config.systemInstruction`.
      api: "google-generative-ai",
      single: { model: "m", contents: [], config: { systemInstruction: "managed" } },
      multiple: { model: "m", contents: [], config: { systemInstruction: "first\n\nsecond" } },
      missing: { model: "m", contents: [], config: {} },
      expectedMultiple: ["first\n\nsecond"],
      expectedMissing: [],
    },
    {
      // google-vertex.js:355-405 uses the same scalar `config.systemInstruction` shape.
      api: "google-vertex",
      single: { model: "m", contents: [], config: { systemInstruction: "managed" } },
      multiple: { model: "m", contents: [], config: { systemInstruction: "first\n\nsecond" } },
      missing: { model: "m", contents: [], config: {} },
      expectedMultiple: ["first\n\nsecond"],
      expectedMissing: [],
    },
    {
      // Mirrors the system-role strings in Mistral's outgoing messages
      // (mistral-conversations.js:378-399, 627-635).
      api: "mistral-conversations",
      single: { model: "m", stream: true, messages: [{ role: "system", content: "managed" }] },
      multiple: { model: "m", stream: true, messages: [{ role: "system", content: "first" }, { role: "system", content: "second" }] },
      missing: { model: "m", stream: true, messages: [{ role: "user", content: "hello" }] },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
    {
      // pi-messages.js:254-279; types.d.ts:340-355 defines raw system content as a string or TextContent[].
      api: "pi-messages",
      single: { model: "m", context: { messages: [{ role: "system", content: "managed", timestamp: 1 }] }, options: {} },
      multiple: { model: "m", context: { messages: [{ role: "system", content: [{ type: "text", text: "first" }, { type: "text", text: "second" }], timestamp: 1 }] }, options: {} },
      missing: { model: "m", context: { messages: [{ role: "user", content: "hello", timestamp: 1 }] }, options: {} },
      expectedMultiple: ["first", "second"],
      expectedMissing: [],
    },
  ];

  for (const row of cases) {
    assert.deepEqual(requestMaterial(row.api, row.single)?.system, ["managed"], `${row.api}: single system string`);
    assert.deepEqual(requestMaterial(row.api, row.multiple)?.system, row.expectedMultiple, `${row.api}: multi-part or scalar system bytes`);
    assert.deepEqual(requestMaterial(row.api, row.missing)?.system, row.expectedMissing, `${row.api}: missing system`);
    if (row.api !== "openai-completions") {
      const material = requestMaterial(row.api, row.single);
      assert.deepEqual(Object.keys(material), ["system"], `${row.api}: tool material remains unknown`);
      assert.equal(completeMaterial(material), false, `${row.api}: unknown tool schemas cannot authorize a marker`);
    }
  }
  assert.equal(requestMaterial("pi-messages", {
    model: "m", context: { messages: [{ role: "system", content: "base", sections: { magic_context: "managed" }, timestamp: 1 }] }, options: {},
  }), undefined, "raw structured sections do not reveal the rendered system bytes");
  for (const api of ["unknown-provider-api", "toString", "__proto__"]) {
    assert.equal(requestMaterial(api, { system: "must not be read" }), undefined, `${api}: unknown API must remain unavailable`);
  }
});

test("Google system instruction comes from Pi's nested config field", () => {
  const payload = { model: "m", contents: [], config: { systemInstruction: "exact managed bytes" } };
  assert.deepEqual(requestMaterial("google-generative-ai", payload), { system: ["exact managed bytes"] }, "Google's configured instruction was not read");
  assert.deepEqual(requestMaterial("google-vertex", payload), { system: ["exact managed bytes"] }, "Vertex's configured instruction was not read");
  assert.deepEqual(requestMaterial("google-generative-ai", { model: "m", contents: [], config: {}, systemInstruction: "wrong field" }), { system: [] });
  assert.equal(requestMaterial("google-generative-ai", { model: "m", contents: [], config: { systemInstruction: { parts: [{ text: "one" }, { text: "two" }] } } }), undefined, "a non-Pi multi-part shape must not be flattened");
});

test("OpenAI Responses instructions precede system input items when present", () => {
  const payload = {
    instructions: "Provider instructions.",
    input: [{ role: "developer", content: "Developer item." }, { role: "system", content: "System item." }],
  };
  assert.deepEqual(requestMaterial("openai-responses", payload)?.system, [
    "Provider instructions.", "Developer item.", "System item.",
  ]);
});

test("Anthropic text blocks remain separate in the provider payload", () => {
  const payload = {
    model: "m",
    system: [{ type: "text", text: "first exact block" }, { type: "text", text: "second exact block" }],
    messages: [],
    stream: true,
  };
  assert.deepEqual(requestMaterial("anthropic-messages", payload)?.system, ["first exact block", "second exact block"], "Anthropic text blocks were joined or reordered");
});

const preparedProviderPrompt = "Magic Context's exact prepared prompt.";
const orderedProviderCases = [
  {
    name: "Anthropic",
    api: "anthropic-messages",
    payload: {
      system: [
        { type: "text", text: "You are Claude Code, Anthropic's official CLI for Claude." },
        { type: "text", text: preparedProviderPrompt },
      ],
      messages: [{ role: "system", content: [{ type: "text", text: "Later system update." }, { type: "tool_addition", tool: {} }] }],
    },
    expected: ["You are Claude Code, Anthropic's official CLI for Claude.", preparedProviderPrompt, "Later system update."],
  },
  {
    name: "OpenAI Responses",
    api: "openai-responses",
    payload: {
      input: [
        { role: "developer", content: preparedProviderPrompt },
        { role: "system", content: "Later system item." },
      ],
    },
    expected: [preparedProviderPrompt, "Later system item."],
  },
  {
    name: "Codex Responses",
    api: "openai-codex-responses",
    payload: {
      instructions: preparedProviderPrompt,
      input: [{ role: "developer", content: "Provider-owned developer item." }],
    },
    expected: [preparedProviderPrompt, "Provider-owned developer item."],
  },
  {
    name: "Bedrock",
    api: "bedrock-converse-stream",
    payload: {
      system: [
        { text: "Provider-owned preface." },
        { text: preparedProviderPrompt },
        { cachePoint: { type: "default" } },
        { text: "Provider-owned tail." },
      ],
      messages: [],
    },
    expected: ["Provider-owned preface.", preparedProviderPrompt, "Provider-owned tail."],
  },
];

for (const provider of orderedProviderCases) {
  test(`MC receives the exact ordered ${provider.name} system blocks`, async () => {
    let checked;
    const lane = checkOnlyLane(async (input) => {
      checked = input;
      const matches = input.systemBlocks.filter((text) => text === preparedProviderPrompt).length;
      return {
        managed: matches === 1,
        reason: matches === 1 ? undefined : "system_prompt_missing",
        expectedDigest: digestSystemText(preparedProviderPrompt),
        blockDigests: input.systemBlocks.map(digestSystemText),
      };
    });
    try {
      await lane.checkSystemPrompt(SESSION, provider.payload, { model: { api: provider.api } });
      assert.deepEqual(checked, { sessionId: SESSION, systemBlocks: provider.expected });
    } finally {
      await lane.dispose();
    }
  });
}

test("an empty provider system block list remains unavailable", async () => {
  const checks = [];
  const lane = checkOnlyLane(async (input) => { checks.push(input); return { managed: true }; });
  try {
    assert.throws(
      () => lane.checkSystemPrompt(SESSION, { messages: [{ role: "user", content: "hello" }] }, { model: { api: "openai-completions" } }),
      (error) => error.code === "system_prompt_unavailable",
    );
    assert.deepEqual(checks, [], "an empty block list must not reach Magic Context");
  } finally {
    await lane.dispose();
  }
});

test("unobserved_tools names exactly the sent tools whose definition cannot be counted", () => {
  const { payload } = RECORDED.steps[0].before_provider_request;
  // Pi sends a grammar-constrained tool as `custom` (pi-ai openai-completions.js:1133-1150) and
  // anchors later tool additions on a system message (openai-completions.js:913-921).
  const grammar = { type: "custom", custom: { name: "patch", description: "Apply a patch", format: { type: "grammar", grammar: { syntax: "lark", definition: "start: x" } } } };
  const anchored = { type: "custom", custom: { name: "apply", format: { type: "text" } } };
  const body = structuredClone(payload);
  body.tools.push(grammar);
  body.messages.push({ role: "system", tools: [anchored, { type: "function", function: { name: "late", description: "Late", parameters: { type: "object" } } }] });
  const material = requestMaterial("openai-completions", body);
  assert.deepEqual(material.unobserved_tools, ["apply", "patch"], "an unsent tool was named");
  assert.deepEqual(material.tools.map((tool) => tool.name), ["read", "bash", "edit", "write", "late"]);
  assert.equal(completeMaterial(material), true);
  body.tools.push(grammar);
  assert.equal(requestMaterial("openai-completions", body), undefined, "a tool sent twice was accepted");
});

test("each host fact is built from the recorded Pi events", async (t) => {
  const [step] = RECORDED.steps;
  const sm = recordedJournal(step);
  const { lane, adapter, observedAt } = recordedLane(t, step);
  await recordedStep(lane, step, sm);
  const message = step.message_end.message;
  const scope = { sessionId: SESSION, lineageId: LINEAGE, model: { providerID: "probe", modelID: "probe" }, observedAt };
  const material = requestMaterial("openai-completions", step.before_provider_request.payload);
  assert.deepEqual(adapter.record.facts, [
    {
      kind: "provider_response", ...scope, requestId: "request-1", completedAt: message.timestamp + message.durationMs,
      finishReason: "tool_calls", outcome: "success", usage: { input: 11, cacheRead: 0, cacheWrite: 0, output: 2 }, contextWindow: 32_768 - 1_024, material,
    },
  ]);
  assert.deepEqual(adapter.record.completions, [{ id: SESSION, requestId: "request-1", response: { status: 200, cleanEnd: true } }]);
  assert.deepEqual(adapter.record.usage.map(({ envelope, ...rest }) => rest), [{
    id: SESSION, messages: adapter.record.runs[0].messages, inputTokens: 11, model: "probe/probe", material, outcome: "success",
  }]);
  assert.match(adapter.record.usage[0].envelope, /^[0-9a-f]{64}$/);
  // No fact names a todo: Pi 1.3.0 has no todo surface.
  assert.ok(adapter.record.facts.every((fact) => fact.kind !== "todowrite"));
});

test("a zero provider total is never sent as a usage reading", async (t) => {
  const [step] = RECORDED.steps;
  const recorded = step.message_end.message;
  // Pi starts every response at all-zero usage and keeps it when the provider reports none.
  const zero = { ...recorded.usage, input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 };
  assert.equal(providerUsage(zero), undefined, "a zero reading was sent");
  assert.equal(providerUsage({ ...zero, output: 5 }), undefined, "output alone was sent as prompt usage");
  assert.equal(providerUsage({ ...zero, cacheRead: 3 }).cacheRead, 3);
  assert.equal(providerUsage(undefined), undefined);
  const sm = recordedJournal(step);
  const { lane, adapter } = recordedLane(t, step);
  await recordedStep(lane, step, sm, { message: { ...recorded, usage: zero } });
  const fact = adapter.record.facts.find((f) => f.kind === "provider_response");
  assert.equal(fact.outcome, "success");
  assert.equal("usage" in fact, false, "a zero reading was sent");
  assert.deepEqual(adapter.record.usage, [], "a zero reading was bound to the request");
});

test("a failed or aborted response is reported with its outcome and no usage binding", () => {
  const [step] = RECORDED.steps;
  const published = { session: SESSION, receipt: { lineage_id: LINEAGE, request_id: "r" }, host: { model: { provider: "probe", id: "probe" }, contextWindow: 100 } };
  const message = step.message_end.message;
  const failed = providerResponseFact(published, { ...message, stopReason: "error", errorMessage: "400 PROBE_FAILURE" }, { observedAt: Date.now() });
  assert.equal(failed.outcome, "failed");
  assert.deepEqual(failed.error, { message: "400 PROBE_FAILURE" });
  assert.equal(providerResponseFact(published, { ...message, stopReason: "aborted" }, { observedAt: Date.now() }).outcome, "aborted");
  assert.equal(providerResponseFact(published, { ...message, model: "other" }, { observedAt: Date.now() }), undefined, "another model's response was attributed");
  assert.equal(providerResponseFact(published, { ...message, stopReason: "deferred" }, { observedAt: Date.now() }), undefined);
});

test("the native marker waits without a durably applied covering view", async (t) => {
  const [step] = RECORDED.steps;
  const sm = recordedJournal(step);
  const cut = { summary: "Covered history", tokensBefore: 40, firstKeptEntryId: (branch) => branch.at(-1).id };
  const { lane, adapter } = recordedLane(t, step, { cut });
  const before = sm.entries.length;
  const view = await recordedStep(lane, step, sm);
  assert.deepEqual(view.messages, step.context.messages, "the turn was not served");
  assert.deepEqual(adapter.record.markers, [], "Magic Context was asked to cut without an applied view");
  assert.equal(sm.entries.length, before, "a compaction entry was written without an applied view");
});

test("the native marker waits when any required value is missing and the turn is still served", async (t) => {
  const [step] = RECORDED.steps;
  const sm = recordedJournal(step);
  const cut = { summary: "Covered history", tokensBefore: 40, firstKeptEntryId: (branch) => branch.at(-1).id };
  const { lane, adapter } = recordedLane(t, step, { cut, receipt: APPLIED });
  const before = sm.entries.length;
  // A request body in no shape `requestMaterial` reads yields no material, so the marker is
  // never asked and no system prompt is reported.
  const view = await recordedStep(lane, step, sm, { payload: { model: "probe", system: "unread shape" } });
  assert.deepEqual(view.messages, step.context.messages);
  assert.deepEqual(adapter.record.markers, []);
  assert.equal(sm.entries.length, before);
  assert.equal(adapter.record.facts.some((fact) => fact.kind === "system_prompt"), false, "a system prompt was guessed");
  const inputs = { messages: [{ id: "u1" }], model: "probe/probe", envelope: "e", contextWindow: 100, material: { system: [], tools: [], unobserved_tools: [] } };
  for (const missing of ["messages", "model", "envelope", "contextWindow", "material"]) {
    const outcome = await advanceMarker(adapter, SESSION, adapter.receipt(SESSION), { ...inputs, [missing]: undefined });
    assert.equal(outcome.reason, "host-envelope-unavailable", missing);
  }
  assert.deepEqual(adapter.record.markers, [], "Magic Context was asked with an input missing");
});

test("the native marker writes one complete compaction entry once the covering view is applied", async (t) => {
  const second = RECORDED.steps[1];
  const sm = recordedJournal(second);
  const cut = { summary: "Covered history", tokensBefore: 40, firstKeptEntryId: (branch) => branch.find((e) => e.message?.role === "assistant").id };
  const { lane, adapter } = recordedLane(t, second, { cut, receipt: APPLIED });
  const leaf = sm.getLeafId();
  await recordedStep(lane, second, sm);
  const [marker] = adapter.record.markers;
  assert.equal(marker.receipt.request_id, "request-1");
  assert.deepEqual(marker.inputs.material, requestMaterial("openai-completions", second.before_provider_request.payload));
  assert.equal(marker.inputs.model, "probe/probe");
  assert.equal(marker.inputs.contextWindow, 32_768 - 1_024);
  assert.deepEqual(marker.inputs.messages.map((entry) => entry.id), adapter.record.runs[0].messages.map((entry) => entry.id));
  const written = sm.entries.at(-1);
  const kept = sm.entries.find((e) => e.message?.role === "assistant").id;
  assert.deepEqual({ ...written, id: undefined }, {
    type: "compaction", id: undefined, parentId: leaf, summary: "Covered history", firstKeptEntryId: kept, tokensBefore: 40,
    details: { source: "magic-context", lastCompactedOrdinal: 1 }, fromHook: true,
  });
  assert.equal(sm.getLeafId(), written.id);
  // The next step's context, as Pi projects it after the cut, binds the compaction as a marker.
  const summary = { role: "compactionSummary", summary: "Covered history", tokensBefore: 40, timestamp: 0 };
  const next = [summary, ...second.context.messages.slice(1)];
  assert.deepEqual(bindEntries(sm, next).map((entry) => entry.type), ["compaction", "message", "message"]);
});

test("a compaction Pi would have to complete with a guess, or fail to write, leaves the branch unchanged", () => {
  const sm = fakeJournal("cut-session");
  const question = sm.appendMessage(user("question"));
  sm.appendMessage(assistant("answer"));
  const owner = createJournalOwner("cut-session");
  try {
    owner.attach(sm);
    for (const args of [
      ["summary", undefined, 10], ["", question, 10], ["summary", "not-on-branch", 10], ["summary", question, -1],
      ["summary", question, 10, [1]], ["summary", question, 10, undefined, "yes"],
    ]) {
      const before = sm.entries.length;
      assert.throws(() => owner.reload("cut-session").appendCompaction(...args), { code: "journal_compaction_incomplete" }, `a compaction was accepted for ${JSON.stringify(args)}`);
      assert.equal(sm.entries.length, before, `an incomplete compaction was written for ${JSON.stringify(args)}`);
    }
    // Pi adds the entry and moves the leaf before writing its line, so when that write fails
    // (simulated here with ENOSPC) the leaf must be moved back to where it was.
    const leaf = sm.getLeafId();
    const failing = { ...sm, appendCompaction(...args) { sm.appendCompaction(...args); throw new Error("ENOSPC"); } };
    owner.attach(failing);
    assert.throws(() => owner.reload("cut-session").appendCompaction("summary", question, 10), /ENOSPC/);
    assert.equal(sm.getLeafId(), leaf, "the branch still runs through a compaction whose write failed");
    owner.attach(sm);
    const id = owner.reload("cut-session").appendCompaction("summary", question, 10, { source: "magic-context" }, true);
    assert.equal(sm.getLeafId(), id);
  } finally {
    owner.release();
  }
});

test("the bridge hands the allowed request body to the lane and serves the turn when observing it fails", async (t) => {
  const module = await fakeModule(t, () => {});
  const seen = [];
  const lane = {
    async prepareSystemPrompt() {}, async checkSystemPrompt() {},
    async transform({ messages }) { return { messages }; },
    dispatched(session, payload) { seen.push({ session, payload: structuredClone(payload) }); throw new Error("observation failed"); },
    async onSessionDeleted() {},
    async dispose() {},
  };
  const reports = [];
  const pi = fakePi({ sessionManager: fakeJournal(), model: MODEL });
  const bridge = createBridge({ settings: module.settings, magicContextOwnsHistory: true, report: (entry) => reports.push(entry), loadMagicContext: async () => lane });
  bridge.register(pi.api);
  const outcome = await pi.step([user("hello")]);
  assert.equal(outcome.sent, true, "a failed observation stopped the turn");
  assert.deepEqual(seen, [{ session: SESSION, payload: { model: "probe", messages: [user("hello")] } }]);
  assert.ok(reports.some((entry) => entry.code === "THALAMUS_MC_DISPATCH_FAILED"));
  await pi.emit("session_shutdown", { reason: "quit" });
  await bridge.idle();
});

test("explicit Pi deletion calls MC exactly once for the bridged session", async (t) => {
  const f = await lane(t, (_call, response) => answer(response, Buffer.from("MC memory")));
  await f.step();
  assert.equal(f.bridge.sessionDeleted(SESSION), undefined);
  f.bridge.sessionDeleted(SESSION);
  await f.bridge.idle();
  assert.deepEqual(f.stub.deletions, [SESSION], "permanent deletion must reach the bound MC adapter once");
  assert.equal(f.stub.disposed, 1);
  assert.equal(f.bridge.stats().sessions, 0);
});

test("explicit Pi deletion never calls MC for a non-bridged session", async (t) => {
  const f = await lane(t, (_call, response) => answer(response, Buffer.from("MC memory")));
  await f.step();
  f.bridge.sessionDeleted("not-bridged");
  await f.bridge.idle();
  assert.deepEqual(f.stub.deletions, [], "a non-bridged session must not delete through another session's lane");
  assert.equal(f.bridge.stats().sessions, 1);
});

test("Pi deletion is non-blocking and logs only the fixed failure reason", async (t) => {
  const f = await lane(t, (_call, response) => answer(response, Buffer.from("MC memory")));
  await f.step();
  let finish;
  const held = new Promise((resolve) => { finish = resolve; });
  t.after(() => finish());
  f.stub.deleteGate = () => held;
  f.stub.deleteError = new Error("secret upstream detail");
  assert.equal(f.bridge.sessionDeleted(SESSION), undefined);
  await waitFor(() => f.stub.deletions.length === 1, "the delete call");
  assert.equal(f.stub.disposed, 0);
  finish();
  await f.bridge.idle();
  assert.equal(f.stub.disposed, 1);
  assert.equal(f.bridge.stats().sessions, 0);
  assert.equal(f.reports.filter((r) => r.code === "THALAMUS_MC_DELETE_FAILED").length, 1);
  assert.equal(f.reports.find((r) => r.code === "THALAMUS_MC_DELETE_FAILED").reason, "delete_failed");
  assert.ok(!JSON.stringify(f.reports).includes("secret upstream detail"));
});

test("Pi shutdown preserves the resumable MC conversation and only disposes", async (t) => {
  const f = await lane(t, (_call, response) => answer(response, Buffer.from("MC memory")));
  await f.step();
  assert.equal(f.pi.handlers.has("session_deleted"), false);
  await f.pi.emit("session_shutdown", { reason: "quit" });
  await f.bridge.idle();
  await waitFor(() => f.stub.disposed === 1, "shutdown disposal");
  assert.deepEqual(f.stub.deletions, [], "shutdown is not permanent session deletion");
});
