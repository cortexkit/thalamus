import assert from "node:assert/strict";
import test from "node:test";
import { createBridge } from "../bridge.mjs";
import { canonical, digest, modelView } from "../shim/digest.mjs";
import { createShim, HANDSHAKE, NOT_EXECUTED, REFUSAL_REASON, STEP, SYSTEM } from "../shim/index.mjs";
import { shimEnvelope, shimExchange } from "../shim/transport.mjs";
import { STOCK_TITLE_PROMPT } from "../opencode-title.mjs";
import { apply, compile } from "../shim/view.mjs";
import { envFor, httpServer, json } from "./helpers.mjs";
import { createWindow } from "../shim/window.mjs";
import { createCost } from "../shim/cost.mjs";
import { numberParts as windowNumbers, exposeModelText as windowExposeModelText } from "../shim/tags.mjs";
import { createPersistence, ordinalMap, ordinalRanges } from "../shim/persist.mjs";
import { mkdtemp, rm, stat, readFile } from "node:fs/promises";
import { resolve } from "node:path";

const SESSION = "ses_shim";
const refusal = { message: "THALAMUS_MODEL_SEND_REFUSED", code: "THALAMUS_MODEL_SEND_REFUSED", retryable: true, reason: REFUSAL_REASON };

// A fresh message object, as OpenCode builds anew on every call.
function msg(id, { role = "user", text = `text of ${id}`, completed = true, parts } = {}) {
  const info = { id, sessionID: SESSION, role, time: { created: 1 } };
  if (role === "assistant" && completed) info.time.completed = 2;
  // Parts OpenCode stores always carry an id; the shim treats an id-less part as one a
  // plugin added for a single step.
  return { info, parts: parts ?? [{ id: `prt_${id}_0`, type: "text", text }, { id: `prt_${id}_1`, type: "reasoning", text: `thinking ${id}` }] };
}

function history(ids, options = {}) {
  return ids.map((id) => msg(id, options[id]));
}

// A stand-in for the module's shim routes with the same contract as the Rust
// endpoints: a durable message list and cursor per session, and a settable view.
async function shimModule(t, { maxBody = 1_048_576, other } = {}) {
  const sessions = new Map();
  const requests = [];
  const views = new Map();
  const limits = new Map();
  const prefixes = new Map();
  const batchWaiters = [];
  const watchers = [];
  const watchWaiters = [];
  let watchSeq = 0;
  let fault = null;
  const stateOf = (id) => {
    if (!sessions.has(id)) sessions.set(id, { messages: [], cursor: { last_mid: null, last_digest: null } });
    return sessions.get(id);
  };
  const service = await httpServer(async (request, response, body) => {
    requests.push({ path: request.url, body, bytes: Number(request.headers["content-length"]) });
    if (other && !request.url.startsWith("/bridge/v3/") && !request.url.startsWith("/bridge/v4/")) return other(request, response, body);
    if (fault) return fault(request, response, body);
    if (request.url.startsWith("/bridge/v4/")) {
      if (request.url.includes("/watch?")) {
        watchers.push({ response, request: Object.fromEntries(new URL(request.url, "http://test").searchParams) });
        for (const wake of watchWaiters.splice(0)) wake();
        return;
      }
      const reply = { protocol_version: 4, request_id: body.request_id };
      const state = stateOf(body.session_id);
      if (request.url.endsWith("/open")) {
        const view = views.get(body.session_id) ?? { version: 0, edits: [] };
        // A live tool gate record, as the module's open reply carries for an admitted session.
        const tool_gate = { schema: 1, launch_epoch: "6f1c2c1e-3a4b-4c5d-8e9f-0a1b2c3d4e5f", revision: 1,
          session_id: body.session_id, active: true, recorded: true, serving: "live" };
        return json(response, { ...reply, ...windowInitial(), render_tags: false,
          view: { view_version: view.version, edits: view.edits }, limits: limits.get(body.session_id), tool_gate });
      }
      assert.ok(request.url.endsWith("/batch"));
      const assigned = body.messages.map((message) => {
        if (!state.messages.includes(message.mid)) state.messages.push(message.mid);
        return { mid: message.mid, ordinal: state.messages.indexOf(message.mid) };
      });
      json(response, { ...reply, accepted: true, assigned });
      for (const wake of batchWaiters.splice(0)) wake();
      return;
    }
    const state = stateOf(body.session_id);
    const view = views.get(body.session_id) ?? { version: 0, edits: [] };
    const reply = { protocol_version: 3, request_id: body.request_id };
    if (request.url === SYSTEM) {
      const frozen = prefixes.get(body.session_id);
      if (!frozen || frozen.model !== body.model) prefixes.set(body.session_id, { model: body.model, host: body.host_system });
      return json(response, { ...reply, system: prefixes.get(body.session_id).host + "\n\nPersona\n\nAFT\n\nMagic Context" });
    }
    if (request.url === HANDSHAKE) {
      return json(response, { ...reply, cursor: { ...state.cursor, view_version: view.version }, max_body_bytes: maxBody });
    }
    assert.equal(request.url, STEP);
    assert.ok(request.headers["content-length"] <= maxBody, "page exceeded the module's body cap");
    if (body.reset) {
      state.messages = [];
      state.cursor = { last_mid: null, last_digest: null };
    } else if (body.base.last_mid !== state.cursor.last_mid || body.base.last_digest !== state.cursor.last_digest) {
      return json(response, { ...reply, accepted: false, reason: "cursor_mismatch", cursor: { ...state.cursor, view_version: view.version } });
    }
    for (const entry of body.messages) {
      assert.equal(entry.digest, digest(entry.message), "plugin sent a digest that does not match its message");
      state.messages.push(entry.id);
      state.cursor = { last_mid: entry.id, last_digest: entry.digest };
    }
    const out = { ...reply, accepted: true, cursor: { ...state.cursor, view_version: view.version } };
    if (body.final) out.view = body.view_version === view.version ? { view_version: view.version } : { view_version: view.version, edits: view.edits };
    if (body.final && limits.has(body.session_id)) out.limits = limits.get(body.session_id);
    return json(response, out);
  });
  t.after(() => service.close());
  return {
    ...service, requests, sessions, views, limits,
    settings: { origin: service.url, token: "private-test-token" },
    steps: () => requests.filter((r) => r.path === STEP),
    async pushLimits(value) {
      while (!watchers.length) await new Promise((resolve) => watchWaiters.push(resolve));
      const watcher = watchers.shift();
      limits.set(SESSION, value);
      json(watcher.response, { protocol_version: 4, request_id: watcher.request.request_id, seq: ++watchSeq, limits: value,
        tool_gate: { schema: 1, launch_epoch: "6f1c2c1e-3a4b-4c5d-8e9f-0a1b2c3d4e5f", revision: 1,
          session_id: SESSION, active: true, recorded: true, serving: "live" } });
      while (!watchers.length) await new Promise((resolve) => watchWaiters.push(resolve));
    },
    handshakes: () => requests.filter((r) => r.path === HANDSHAKE),
    async batches(count) {
      while (requests.filter((r) => r.path === "/bridge/v4/shim/batch").length < count) {
        await new Promise((resolve) => batchWaiters.push(resolve));
      }
      return requests.filter((r) => r.path === "/bridge/v4/shim/batch");
    },
    setFault(handler) { fault = handler; },
  };
}

test("canonical form is sorted-key compact JSON with JSON.stringify's value rules", () => {
  assert.equal(
    canonical({ b: [1, undefined, "\u2028"], a: { d: 1.5e21, c: undefined, e: null } }),
    '{"a":{"d":1.5e+21,"e":null},"b":[1,null,"\u2028"]}',
  );
});

// Pinned vectors: a user message and an assistant message from OpenCode 1.18.35's
// message schema, with the canonical model view each digest covers.
const USER_VECTOR = {
  parts: [
    { id: "prt_1", type: "text", text: "héllo \u2028 \"q\"", synthetic: true, time: { start: 1, end: 2 } },
    { id: "prt_2", type: "tool", tool: "bash", callID: "call_1", state: { status: "completed", input: { command: "ls" }, output: "ok", title: "ls", metadata: { exit: 0 }, time: { start: 1, end: 2, compacted: 5 } } },
    { id: "prt_3", type: "step-finish", tokens: { input: 1 } },
  ],
  info: { id: "msg_vec", sessionID: "ses_vec", role: "user", time: { created: 1700000000000 }, agent: "build", model: { providerID: "anthropic", modelID: "claude", variant: "high" }, summary: { diffs: [] } },
  extra: "not part of the digest",
};
const ASSISTANT_VECTOR = {
  info: { id: "msg_a", sessionID: "ses_vec", role: "assistant", parentID: "msg_vec", providerID: "anthropic", modelID: "claude", agent: "build", mode: "build", path: { cwd: "/w", root: "/w" }, cost: 0.5, tokens: { input: 1, output: 2, reasoning: 0, cache: { read: 0, write: 0 } }, finish: "stop", time: { created: 1, completed: 2 } },
  parts: [
    { id: "p0", type: "step-start" },
    { id: "p1", type: "reasoning", text: "think", metadata: { anthropic: { signature: "sig" } }, time: { start: 1, end: 2 } },
    { id: "p2", type: "tool", tool: "read", callID: "c1", metadata: { providerExecuted: false }, state: { status: "error", input: { path: "a" }, error: "Tool execution aborted", metadata: { interrupted: true, output: "partial" }, time: { start: 1, end: 2 } } },
    { id: "p3", type: "file", mime: "image/png", url: "data:image/png;base64,AA", filename: "a.png", source: { x: 1 } },
  ],
};

test("digest is SHA-256 over the canonical model view, pinned by vectors", () => {
  assert.equal(
    canonical(modelView(USER_VECTOR)),
    '{"info":{"agent":"build","id":"msg_vec","model":{"modelID":"claude","providerID":"anthropic","variant":"high"},"role":"user"},' +
      '"parts":[{"text":"héllo \u2028 \\"q\\"","type":"text"},{"callID":"call_1","state":{"compacted":true,"input":{"command":"ls"},"output":"ok","status":"completed"},"tool":"bash","type":"tool"},{"type":"step-finish"}]}',
  );
  assert.equal(digest(USER_VECTOR), "bb2bfd1c99dced6a9ece0e335298f3c1030900220f83d13c93f9b4bfdef320c4");
  assert.equal(
    canonical(modelView(ASSISTANT_VECTOR)),
    '{"info":{"agent":"build","error":null,"id":"msg_a","modelID":"claude","providerID":"anthropic","role":"assistant"},' +
      '"parts":[{"type":"step-start"},{"metadata":{"anthropic":{"signature":"sig"}},"text":"think","type":"reasoning"},' +
      '{"callID":"c1","metadata":{"providerExecuted":false},"state":{"error":"Tool execution aborted","input":{"path":"a"},"interrupted":{"output":"partial"},"status":"error"},"tool":"read","type":"tool"},' +
      '{"filename":"a.png","mime":"image/png","type":"file","url":"data:image/png;base64,AA"}]}',
  );
  assert.equal(digest(ASSISTANT_VECTOR), "77649864ed96d1df13542155ec0756c7a18f4994cace91a9ddfe5fd9febc85f6");
  // Same content in another key order and as other objects: the same digest.
  assert.equal(digest(JSON.parse(JSON.stringify({ info: { ...USER_VECTOR.info }, parts: USER_VECTOR.parts }))), digest(USER_VECTOR));
});

test("digest ignores bookkeeping OpenCode writes after completion and covers what the model sees", () => {
  const changed = (edit) => {
    const copy = structuredClone(ASSISTANT_VECTOR);
    edit(copy);
    return digest(copy) !== digest(ASSISTANT_VECTOR);
  };
  for (const [name, edit] of [
    ["tokens", (m) => { m.info.tokens.output = 99; }],
    ["cost", (m) => { m.info.cost = 9; }],
    ["finish", (m) => { m.info.finish = "tool-calls"; }],
    ["completion time", (m) => { m.info.time.completed = 99; }],
    ["structured output", (m) => { m.info.structured = { a: 1 }; }],
    ["part time", (m) => { m.parts[1].time.end = 99; }],
    ["part id", (m) => { m.parts[1].id = "other"; }],
  ]) assert.equal(changed(edit), false, `${name} changed the digest`);
  for (const [name, edit] of [
    ["reasoning text", (m) => { m.parts[1].text = "other"; }],
    ["signature", (m) => { m.parts[1].metadata.anthropic.signature = "other"; }],
    ["error", (m) => { m.info.error = { name: "ContentFilterError", data: {} }; }],
    ["model", (m) => { m.info.modelID = "other"; }],
    ["a removed part", (m) => { m.parts.pop(); }],
    ["an added invisible part", (m) => { m.parts.push({ id: "p9", type: "patch", hash: "h", files: [] }); }],
  ]) assert.equal(changed(edit), true, `${name} did not change the digest`);
  // Prune (session/compaction.ts) marks a completed tool output compacted; the
  // provider then sees a placeholder instead of the output.
  const pruned = structuredClone(USER_VECTOR);
  pruned.parts[1].state.time.compacted = undefined;
  assert.notEqual(digest(pruned), digest(USER_VECTOR));
  const summarized = structuredClone(USER_VECTOR);
  summarized.info.summary = { diffs: [{ file: "a", additions: 1, deletions: 0 }] };
  assert.equal(digest(summarized), digest(USER_VECTOR));
});

test("a summary written to the cursor's user message does not force a resync", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  // Step 1 of a turn: the new user message is the cursor.
  await shim.step(module.settings, SESSION, history(["m1", "a1", "m2"], { a1: { role: "assistant" } }));
  assert.equal(module.sessions.get(SESSION).cursor.last_mid, "m2");
  // OpenCode's session summary then adds diffs to that user message.
  const next = history(["m1", "a1", "m2", "a2"], { a1: { role: "assistant" }, a2: { role: "assistant" } });
  next[2].info.summary = { diffs: [] };
  await shim.step(module.settings, SESSION, next);
  const step = module.steps().at(-1).body;
  assert.equal(step.reset, false, "the summary forced a full resync");
  assert.deepEqual(step.messages.map((m) => m.id), ["a2"]);
  // A changed text part in the cursor message (now a2) still does.
  const edited = history(["m1", "a1", "m2", "a2", "m3"], { a1: { role: "assistant" }, a2: { role: "assistant" } });
  edited[3].parts[0].text = "edited by the host";
  await shim.step(module.settings, SESSION, edited);
  assert.equal(module.steps().at(-1).body.reset, true, "a changed text part did not force a resync");
});

test("cursor is found and only the new messages are sent", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3"]));
  assert.equal(module.handshakes().length, 1);
  assert.equal(module.steps()[0].body.reset, true);
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3", "m4"]));
  const second = module.steps()[1].body;
  assert.equal(second.reset, false, "a valid cursor was ignored");
  assert.deepEqual(second.messages.map((m) => m.id), ["m4"], "a full array was sent although the cursor was valid");
  assert.deepEqual(second.base, { last_mid: "m3", last_digest: digest(msg("m3")) });
  assert.equal(module.handshakes().length, 1, "the cursor was asked for again on a later step");
  assert.deepEqual(module.sessions.get(SESSION).messages, ["m1", "m2", "m3", "m4"]);
});

test("a restarted plugin asks the module for its cursor and sends only the delta", async (t) => {
  const module = await shimModule(t);
  await createShim().step(module.settings, SESSION, history(["m1", "m2"]));
  const restarted = createShim();
  await restarted.step(module.settings, SESSION, history(["m1", "m2", "m3"]));
  assert.equal(module.handshakes().length, 2);
  assert.deepEqual(module.steps().at(-1).body.messages.map((m) => m.id), ["m3"]);
});

test("a missing cursor id means a full resync", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3"]));
  // An undo removed m3 and the user wrote m4 instead.
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m4"]));
  const resync = module.steps().at(-1).body;
  assert.equal(resync.reset, true);
  assert.deepEqual(resync.base, { last_mid: null, last_digest: null });
  assert.deepEqual(resync.messages.map((m) => m.id), ["m1", "m2", "m4"]);
  assert.deepEqual(module.sessions.get(SESSION).messages, ["m1", "m2", "m4"]);
});

test("a changed digest at the cursor means a full resync", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  await shim.step(module.settings, SESSION, history(["m1", "m2"]));
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3"], { m2: { text: "edited by the host" } }));
  const resync = module.steps().at(-1).body;
  assert.equal(resync.reset, true);
  assert.deepEqual(resync.messages.map((m) => m.id), ["m1", "m2", "m3"]);
});

test("the cursor survives the array's start moving past a compaction marker", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3", "m4"]));
  // OpenCode now starts the array at the compaction marker m3: m1 and m2 are gone
  // from the front, so positions have shifted but m4 is still the cursor.
  await shim.step(module.settings, SESSION, history(["m3", "m4", "m5"]));
  const delta = module.steps().at(-1).body;
  assert.equal(delta.reset, false);
  assert.deepEqual(delta.messages.map((m) => m.id), ["m5"]);
  assert.deepEqual(module.sessions.get(SESSION).messages, ["m1", "m2", "m3", "m4", "m5"]);
});

test("the in-progress assistant message is always sent and never acknowledged", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const options = { a1: { role: "assistant", completed: false } };
  await shim.step(module.settings, SESSION, history(["m1", "a1"], options));
  await shim.step(module.settings, SESSION, history(["m1", "a1"], options));
  for (const step of module.steps()) {
    assert.deepEqual(step.body.pending.map((m) => m.info.id), ["a1"]);
  }
  assert.deepEqual(module.steps()[1].body.messages, []);
  assert.equal(module.sessions.get(SESSION).cursor.last_mid, "m1");
  await shim.step(module.settings, SESSION, history(["m1", "a1", "m2"]));
  const done = module.steps().at(-1).body;
  assert.deepEqual(done.messages.map((m) => m.id), ["a1", "m2"]);
  assert.deepEqual(done.pending, []);
});

test("a full resync is paged under the module's body cap", async (t) => {
  const maxBody = 16_384;
  const module = await shimModule(t, { maxBody });
  const shim = createShim();
  const ids = Array.from({ length: 300 }, (_, i) => `m${i}`);
  await shim.step(module.settings, SESSION, history(ids));
  const pages = module.steps();
  assert.ok(pages.length > 1, "resync was not paged");
  assert.ok(pages.every((p) => p.bytes <= maxBody));
  assert.equal(pages[0].body.reset, true);
  assert.ok(pages.slice(1).every((p) => p.body.reset === false));
  assert.deepEqual(pages.map((p) => p.body.final), [...pages.slice(1).map(() => false), true]);
  assert.deepEqual(module.sessions.get(SESSION).messages, ids);
});

test("a cursor mismatch makes one fresh handshake and then succeeds", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  await shim.step(module.settings, SESSION, history(["m1", "m2"]));
  // Another writer advanced the module past what this plugin last saw.
  const other = createShim();
  await other.step(module.settings, SESSION, history(["m1", "m2", "m3"]));
  await shim.step(module.settings, SESSION, history(["m1", "m2", "m3", "m4"]));
  assert.deepEqual(module.steps().at(-1).body.messages.map((m) => m.id), ["m4"]);
  assert.deepEqual(module.sessions.get(SESSION).messages, ["m1", "m2", "m3", "m4"]);
});

const EDITS = [
  { op: "replace", from_mid: "m1", through_mid: "m2", messages: [{ info: { id: "summary", sessionID: SESSION, role: "user" }, parts: [{ type: "text", text: "summary of m1-m2" }] }] },
  { op: "prepend", mid: "m3", part: 0, text: "§3§ ", field: "text" },
  { op: "append", mid: "m3", part: 0, text: " [end]", field: "text" },
  { op: "replace_text", mid: "m4", part: 0, text: "[placeholder]", field: "text" },
  { op: "remove_part", mid: "m4", part: 1 },
  { op: "prepend", mid: "m5", part: 0, text: "§5§ ", field: "output" },
  { op: "drop", from_mid: "m6", through_mid: "m6" },
];

function toolMessage(id) {
  return { info: { id, sessionID: SESSION, role: "assistant", time: { created: 1, completed: 2 } }, parts: [{ type: "tool", tool: "bash", state: { status: "completed", output: "listing" } }] };
}

const ids = ["m1", "m2", "m3", "m4", "m5", "m6", "m7"];
const fresh = () => ids.map((id) => (id === "m5" ? toolMessage(id) : msg(id)));

test("view edits apply by id and part index and re-apply byte-identically", async (t) => {
  const module = await shimModule(t);
  module.views.set(SESSION, { version: 7, edits: EDITS });
  const shim = createShim();
  const first = fresh();
  await shim.step(module.settings, SESSION, first);
  const bytes = JSON.stringify(first);
  assert.deepEqual(first.map((m) => m.info.id), ["summary", "m3", "m4", "m5", "m7"]);
  assert.equal(first[1].parts[0].text, "§3§ text of m3 [end]");
  assert.deepEqual(first[2].parts, [{ id: "prt_m4_0", type: "text", text: "[placeholder]" }]);
  assert.equal(first[3].parts[0].state.output, "§5§ listing");
  // OpenCode's later processing may change the objects it was handed.
  first[0].parts.push({ type: "text", text: "host addition" });
  first[0].info.id = "changed";
  for (let call = 0; call < 3; call++) {
    const again = fresh();
    await shim.step(module.settings, SESSION, again);
    assert.equal(JSON.stringify(again), bytes, `re-apply ${call} was not byte-identical`);
  }
  // Only the first step carried the edits; later steps re-applied the cache.
  const views = module.steps().map((s) => s.body.view_version);
  assert.deepEqual(views, [null, 7, 7, 7]);
});

test("a send appended to a tagged tool result follows the tag and the tool's text, byte-identically", async (t) => {
  const module = await shimModule(t);
  // The runner orders a tag's prepend before the send's append on the same output.
  module.views.set(SESSION, {
    version: 9,
    edits: [
      { op: "prepend", mid: "m5", part: 0, text: "§5§ ", field: "output" },
      { op: "append", mid: "m5", part: 0, text: "\n\nreminder", field: "output" },
    ],
  });
  const shim = createShim();
  const first = fresh();
  await shim.step(module.settings, SESSION, first);
  assert.equal(first[4].parts[0].state.output, "§5§ listing\n\nreminder");
  const bytes = JSON.stringify(first);
  const again = fresh();
  await shim.step(module.settings, SESSION, again);
  assert.equal(JSON.stringify(again), bytes);
  // The host's own tool part is a copy the shim never changes.
  assert.equal(fresh()[4].parts[0].state.output, "listing");
});

test("a new view version replaces the cached edits", async (t) => {
  const module = await shimModule(t);
  module.views.set(SESSION, { version: 1, edits: [{ op: "drop", from_mid: "m1", through_mid: "m1" }] });
  const shim = createShim();
  const one = history(["m1", "m2"]);
  await shim.step(module.settings, SESSION, one);
  assert.deepEqual(one.map((m) => m.info.id), ["m2"]);
  module.views.set(SESSION, { version: 2, edits: [{ op: "drop", from_mid: "m2", through_mid: "m2" }] });
  const two = history(["m1", "m2"]);
  await shim.step(module.settings, SESSION, two);
  assert.deepEqual(two.map((m) => m.info.id), ["m1"]);
  assert.equal(shim.cached(SESSION).version, 2);
});

test("an unreachable module refuses the step and applies neither the raw array nor a stale view", async (t) => {
  const module = await shimModule(t);
  module.views.set(SESSION, { version: 1, edits: [{ op: "prepend", mid: "m1", part: 0, text: "TAG " }] });
  const reports = [];
  const shim = createShim({ report: (entry) => reports.push(entry), budgetMs: 2_000 });
  await shim.step(module.settings, SESSION, history(["m1"]));
  assert.ok(shim.cached(SESSION), "the view was not cached");
  await module.close();
  const raw = history(["m1", "m2"]);
  const snapshot = JSON.stringify(raw);
  await assert.rejects(shim.step(module.settings, SESSION, raw), refusal);
  assert.equal(JSON.stringify(raw), snapshot, "a stale view was applied while the module was down");
  assert.equal(reports.at(-1).code, "THALAMUS_SHIM_REFUSED");
});

for (const [name, fault] of [
  ["a non-200 status", (_req, res) => json(res, { error: "shim_unavailable" }, 503)],
  ["a reply without a view", (_req, res, body) => json(res, body.final === undefined
    ? { protocol_version: 3, request_id: body.request_id, cursor: { last_mid: null, last_digest: null, view_version: 0 }, max_body_bytes: 1_048_576 }
    : { protocol_version: 3, request_id: body.request_id, accepted: true, cursor: { last_mid: "m1", last_digest: digest(msg("m1")), view_version: 0 } })],
  ["a cursor that is not the last message sent", (_req, res, body) => json(res, body.final === undefined
    ? { protocol_version: 3, request_id: body.request_id, cursor: { last_mid: null, last_digest: null, view_version: 0 }, max_body_bytes: 1_048_576 }
    : { protocol_version: 3, request_id: body.request_id, accepted: true, cursor: { last_mid: "m0", last_digest: digest(msg("m0")), view_version: 0 }, view: { view_version: 0, edits: [] } })],
  ["a malformed edit", (_req, res, body) => json(res, body.final === undefined
    ? { protocol_version: 3, request_id: body.request_id, cursor: { last_mid: null, last_digest: null, view_version: 0 }, max_body_bytes: 1_048_576 }
    : { protocol_version: 3, request_id: body.request_id, accepted: true, cursor: { last_mid: "m1", last_digest: digest(msg("m1")), view_version: 3 }, view: { view_version: 3, edits: [{ op: "explode", mid: "m1" }] } })],
  ["a wrong request id", (_req, res) => json(res, { protocol_version: 3, request_id: "00000000-0000-4000-8000-000000000000" })],
]) {
  test(`${name} refuses the step without changing the messages`, async (t) => {
    const module = await shimModule(t);
    module.setFault(fault);
    const raw = history(["m1"]);
    const snapshot = JSON.stringify(raw);
    await assert.rejects(createShim().step(module.settings, SESSION, raw), refusal);
    assert.equal(JSON.stringify(raw), snapshot);
  });
}

test("session idle keeps the cache and deletion drops it", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  for (const event of [
    { type: "session.idle", properties: { sessionID: SESSION } },
    { type: "session.status", properties: { sessionID: SESSION, status: { type: "idle" } } },
    { type: "session.deleted", properties: { info: { id: SESSION } } },
  ]) {
    await shim.step(module.settings, SESSION, history(["m1"]));
    assert.ok(shim.cached(SESSION));
    shim.event(event, SESSION);
    assert.equal(shim.cached(SESSION) === null, event.type === "session.deleted", `${event.type} has the wrong cache lifecycle`);
  }
  shim.event({ type: "session.status", properties: { sessionID: SESSION, status: { type: "busy" } } }, SESSION);
  assert.equal(module.handshakes().length, 1, "idle must not ask for the cursor again");
});

test("view application handles shifted starts, absent targets and overlaps deterministically", () => {
  const view = compile(1, [
    { op: "drop", from_mid: "gone", through_mid: "m2" },
    { op: "drop", from_mid: "m4", through_mid: "absent" },
    { op: "drop", from_mid: "m4", through_mid: "m5" },
    { op: "drop", from_mid: "m5", through_mid: "m5" },
    { op: "prepend", mid: "absent", part: 0, text: "x" },
    { op: "prepend", mid: "m3", part: 9, text: "x" },
  ]);
  const messages = history(["m1", "m2", "m3", "m4", "m5", "m6"]);
  apply(messages, view);
  assert.deepEqual(messages.map((m) => m.info.id), ["m3", "m6"]);
  assert.equal(messages[0].parts[0].text, "text of m3");
  assert.throws(() => compile(1, [{ op: "prepend", mid: "m1", part: -1, text: "x" }]), { code: "invalid_view" });
  assert.throws(() => compile(-1, []), { code: "invalid_view" });
});

test("bridge routes a runner-managed session's model step through the shim, not the hook check", async (t) => {
  // The same server answers the v2 admission, with the runner flag, and any v2 call.
  const module = await shimModule(t, {
    other: (request, response, body) => json(response, request.url === "/bridge/v2/observe"
      ? { protocol_version: 2, request_id: body.request_id, accepted: true }
      : { protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: true }),
  });
  module.views.set(SESSION, { version: 1, edits: [{ op: "prepend", mid: "m1", part: 0, text: "TAG " }] });
  const b = createBridge({ env: envFor(module.url), report: () => {} });
  t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } }));
  t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } }));
  const output = { messages: history(["m1"]) };
  await b.hooks["experimental.chat.messages.transform"]({}, output);
  assert.equal(output.messages[0].parts[0].text, "TAG text of m1");
  await module.batches(1);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 0, "the full id list went to the hook check");
  await b.hooks["experimental.chat.messages.transform"]({}, { messages: history(["m1", "m2"]) });
  assert.deepEqual((await module.batches(2)).at(-1).body.messages.map((m) => m.mid), ["m2"]);
  b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } });
  await b.hooks["experimental.chat.messages.transform"]({}, { messages: history(["m1", "m2"]) });
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v4/shim/open").length, 2, "deletion did not drop the shim's session state");
  await b.idle();
});

test("bridge refuses a runner-managed step with the model-send refusal when the module is down", async (t) => {
  const service = await httpServer(async (request, response, body) => {
    if (request.url === "/bridge/v2/admit") return json(response, { protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: true });
    json(response, { error: "shim_unavailable" }, 503);
  });
  t.after(() => service.close());
  const b = createBridge({ env: envFor(service.url), report: () => {} });
  const output = { messages: history(["m1"]) };
  const snapshot = JSON.stringify(output);
  await assert.rejects(b.hooks["experimental.chat.messages.transform"]({}, output), refusal);
  assert.equal(JSON.stringify(output), snapshot);
});

// Opt-in measurement (THALAMUS_SHIM_MEASURE=1): a 175,000-message session. Reports
// the bytes each step sends after the first full resync, and the time to apply a
// 50,000-edit cached view to a fresh copy of the array, as OpenCode passes it.
test("measure: 175,000-message session, delta bytes per step and 50,000-edit apply time", { skip: !process.env.THALAMUS_SHIM_MEASURE, timeout: 600_000 }, async (t) => {
  const count = 175_000;
  const module = await shimModule(t);
  const edits = [{ op: "replace", from_mid: "m0", through_mid: "m9999", messages: [{ info: { id: "summary", sessionID: SESSION, role: "user" }, parts: [{ type: "text", text: "summary" }] }] }];
  for (let i = 10_000; edits.length < 50_000; i += 3) {
    const kind = edits.length % 10;
    if (kind < 8) edits.push({ op: "prepend", mid: `m${i}`, part: 0, text: `§${i}§ `, field: "text" });
    else if (kind === 8) edits.push({ op: "remove_part", mid: `m${i}`, part: 1 });
    else edits.push({ op: "replace_text", mid: `m${i}`, part: 0, text: "[dropped]", field: "text" });
  }
  module.views.set(SESSION, { version: 1, edits });
  const shim = createShim({ budgetMs: 600_000 });
  const ids = Array.from({ length: count }, (_, i) => `m${i}`);
  const build = (n) => ids.slice(0, n).map((id) => msg(id));
  let started = performance.now();
  await shim.step(module.settings, SESSION, build(count - 2));
  const resyncMs = performance.now() - started;
  const resync = module.steps();
  const resyncBytes = resync.reduce((sum, r) => sum + r.bytes, 0);
  const perStep = [];
  for (const n of [count - 1, count]) {
    const before = module.requests.length;
    const messages = build(n);
    await shim.step(module.settings, SESSION, messages);
    const sent = module.requests.slice(before);
    assert.deepEqual(sent.map((r) => r.path), [STEP]);
    assert.deepEqual(sent[0].body.messages.map((m) => m.id), [`m${n - 1}`]);
    perStep.push(sent[0].bytes);
  }
  assert.deepEqual(module.sessions.get(SESSION).messages.length, count);
  const view = shim.cached(SESSION);
  const samples = [];
  for (let i = 0; i < 25; i++) {
    const messages = build(count);
    started = performance.now();
    apply(messages, view);
    samples.push(performance.now() - started);
    assert.equal(messages.length, count - 10_000 + 1);
  }
  samples.sort((a, b) => a - b);
  const one = JSON.stringify(msg("m1")).length;
  t.diagnostic(`node ${process.version}; message ~${one} B; full resync of ${count - 2}: ${resync.length} pages, ${resyncBytes} B, ${resyncMs.toFixed(0)} ms`);
  t.diagnostic(`bytes per step after resync (one new message each): ${perStep.join(", ")}`);
  t.diagnostic(`apply of ${view.size} cached edits to ${count} messages: median ${samples[12].toFixed(2)} ms, p90 ${samples[22].toFixed(2)} ms, max ${samples[24].toFixed(2)} ms`);
});

test("replace_part replays byte-identically and never shares replacement objects", () => {
  const replacement = { type: "tool", callID: "c1", state: { status: "completed", output: "short", metadata: { x: 1 } } };
  const view = compile(1, [{ op: "replace_part", mid: "m1", part: 0, value: replacement }]);
  const source = history(["m1"]);
  const first = structuredClone(source);
  apply(first, view);
  const expected = JSON.stringify(first);
  assert.deepEqual(first[0].parts[0], replacement);
  first[0].parts[0].state.output = "host changed";
  first[0].parts[0].state.metadata.x = 99;
  const second = structuredClone(source);
  apply(second, view);
  assert.equal(JSON.stringify(second), expected);
  assert.equal(replacement.state.output, "short");
  assert.equal(source[0].parts[0].text, "text of m1");
  for (const value of [null, [], "text"]) assert.throws(() => compile(1, [{ op: "replace_part", mid: "m1", part: 0, value }]), /invalid_view/);
});

test("insert supports both positions and refuses a missing anchor before edits", () => {
  const source = history(["m1", "m2"]);
  const view = compile(1, [
    { op: "insert", anchor_mid: "m1", position: "before", messages: history(["head"]) },
    { op: "insert", anchor_mid: "m1", position: "after", messages: history(["fold"]) },
    { op: "replace", from_mid: "m1", through_mid: "m1", messages: history(["summary"]) },
  ]);
  const out = structuredClone(source);
  apply(out, view);
  assert.deepEqual(out.map((m) => m.info.id), ["head", "summary", "fold", "m2"]);
  const missing = compile(2, [
    { op: "replace_text", mid: "m1", part: 0, text: "must not change" },
    { op: "insert", anchor_mid: "absent", position: "after", messages: history(["fold"]) },
  ]);
  const before = JSON.stringify(source);
  assert.throws(() => apply(source, missing), /invalid_view/);
  assert.equal(JSON.stringify(source), before);
  assert.throws(() => compile(1, [{ op: "insert", anchor_mid: "m1", position: "around", messages: [] }]), /invalid_view/);
});

test("insert replays byte-identically without sharing messages across steps", () => {
  const edits = ["before", "after"].map((position) => ({ op: "insert", anchor_mid: "m1", position, messages: history([position]) }));
  const view = compile(1, edits);
  const first = history(["m1"]);
  apply(first, view);
  const expected = JSON.stringify(first);
  first[0].parts[0].text = "changed before";
  first[2].parts[0].text = "changed after";
  const second = history(["m1"]);
  apply(second, view);
  assert.equal(JSON.stringify(second), expected);
  assert.equal(edits[0].messages[0].parts[0].text, "text of before");
});

const systemRefused = { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "runner_system_unavailable" };
const systemModel = () => ({ providerID: "probe", id: "probe" });
function systemMessages(id = "m1") {
  const messages = history([id]);
  messages[0].info.agent = "build";
  return messages;
}
const paramsOf = (model, messages) => ({ sessionID: SESSION, model, agent: "build", message: messages[0].info });

for (const order of ["system-first", "messages-first"]) {
  test(`runner system placement and freezing use module bytes in ${order} order`, async (t) => {
    const module = await shimModule(t);
    const shim = createShim();
    const oneStep = async (host, model = systemModel()) => {
      const messages = systemMessages();
      const output = { system: [host] };
      if (order === "messages-first") await shim.step(module.settings, SESSION, messages);
      await shim.system(module.settings, { sessionID: SESSION, model }, output);
      if (order === "system-first") await shim.step(module.settings, SESSION, messages);
      shim.params(paramsOf(model, messages));
      return output.system;
    };
    assert.deepEqual(await oneStep("Host\nToday's date: Monday"), ["Host\nToday's date: Monday\n\nPersona\n\nAFT\n\nMagic Context"]);
    assert.deepEqual(await oneStep("Edited AGENTS.md\nToday's date: Tuesday"), ["Host\nToday's date: Monday\n\nPersona\n\nAFT\n\nMagic Context"]);
    assert.deepEqual(await oneStep("New provider header", { providerID: "other", id: "new" }), ["New provider header\n\nPersona\n\nAFT\n\nMagic Context"]);
    assert.equal(module.requests.filter((r) => r.path === SYSTEM).length, 3, "every request must ask the module, not trust a previous pass");
  });
}

test("runner title passthrough neither captures nor rewrites the pinned title prompt", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = systemModel();
  const title = { system: [STOCK_TITLE_PROMPT] };
  await shim.system(module.settings, { sessionID: SESSION, model }, title);
  assert.deepEqual(title.system, [STOCK_TITLE_PROMPT]);
  assert.equal(module.requests.length, 0, "title was captured as the host prefix");
  shim.params({ sessionID: SESSION, model, agent: "title" });
  assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title" }), systemRefused);
  assert.throws(() => shim.params({ sessionID: SESSION, agent: "build" }), systemRefused);
});

test("runner params refuses tampering and a previous request cannot authorize a missing system hook", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const messages = systemMessages();
  const model = systemModel();
  const output = { system: ["Host"] };
  await shim.step(module.settings, SESSION, messages);
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  shim.params(paramsOf(model, messages));
  output.system[0] = "Another plugin replaced it";
  assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
  await shim.step(module.settings, SESSION, messages);
  assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
});

test("runner system module-down refusal never authorizes raw or cached text", async (t) => {
  const module = await shimModule(t);
  const reports = [];
  const shim = createShim({ report: (r) => reports.push(r) });
  const messages = systemMessages();
  const model = systemModel();
  await shim.step(module.settings, SESSION, messages);
  await shim.system(module.settings, { sessionID: SESSION, model }, { system: ["Frozen host"] });
  shim.params(paramsOf(model, messages));
  await shim.step(module.settings, SESSION, messages);
  await module.close();
  const raw = { system: ["Secret prompt must not be logged"] };
  await assert.rejects(shim.system(module.settings, { sessionID: SESSION, model }, raw), systemRefused);
  assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
  assert.deepEqual(raw.system, ["Secret prompt must not be logged"]);
  assert.deepEqual(reports.at(-1), { code: "THALAMUS_SHIM_REFUSED", reason: "runner_system_unavailable" });
});

test("bridge runner system hooks compose and enforce params while unmanaged sessions stay untouched", async (t) => {
  for (const managed of [true, false]) {
    const module = await shimModule(t, { other: (request, response, body) => json(response, request.url === "/bridge/v2/observe"
      ? { protocol_version: 2, request_id: body.request_id, accepted: true }
      : { protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: managed }) });
    const b = createBridge({ env: envFor(module.url), report: () => {} });
  t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } }));
    const model = systemModel();
    const output = { system: ["Host"] };
    const messages = systemMessages();
    await b.hooks["experimental.chat.system.transform"]({ sessionID: SESSION, model }, output);
    await b.hooks["experimental.chat.messages.transform"]({}, { messages });
    await b.hooks["chat.params"](paramsOf(model, messages));
    assert.deepEqual(output.system, managed ? ["Host\n\nPersona\n\nAFT\n\nMagic Context"] : ["Host"]);
    if (managed) {
      output.system.push("unmanaged entry");
      await assert.rejects(b.hooks["chat.params"](paramsOf(model, messages)), systemRefused);
    }
    await b.idle();
  }
});

for (const [name, fault] of [
  ["refused", (_req, res) => json(res, { error: "shim_unavailable" }, 503)],
  ["malformed", (_req, res, body) => json(res, { protocol_version: 3, request_id: body.request_id, system: null })],
  ["timed out", () => {}],
]) {
  test(`runner system ${name} response refuses without authorizing params`, async (t) => {
    const module = await shimModule(t);
    const shim = createShim({ budgetMs: 100 });
    const model = systemModel();
    const messages = systemMessages();
    await shim.step(module.settings, SESSION, messages);
    module.setFault(fault);
    await assert.rejects(shim.system(module.settings, { sessionID: SESSION, model }, { system: ["Host"] }), systemRefused);
    assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
  });
}

test("runner params rejects a system-first array changed before the messages hook", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const messages = systemMessages();
  const model = systemModel();
  const output = { system: ["Host"] };
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  output.system[0] = "A later plugin changed the composed text";
  await shim.step(module.settings, SESSION, messages);
  assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
});

test("runner restart applies the durable module prefix and a new lineage applies fresh bytes", async (t) => {
  const module = await shimModule(t);
  const step = async (host) => {
    const shim = createShim();
    const model = systemModel();
    const messages = systemMessages();
    const output = { system: [host] };
    await shim.system(module.settings, { sessionID: SESSION, model }, output);
    await shim.step(module.settings, SESSION, messages);
    shim.params(paramsOf(model, messages));
    return output.system;
  };
  assert.deepEqual(await step("Frozen host"), ["Frozen host\n\nPersona\n\nAFT\n\nMagic Context"]);
  assert.deepEqual(await step("Live host after plugin restart"), ["Frozen host\n\nPersona\n\nAFT\n\nMagic Context"]);
  module.setFault((request, response, body) => {
    if (request.url === SYSTEM) return json(response, { protocol_version: 3, request_id: body.request_id, system: "Fresh lineage host\n\nNew plan" });
    module.setFault(null);
    return json(response, { protocol_version: 3, request_id: body.request_id, cursor: { last_mid: null, last_digest: null, view_version: 0 }, max_body_bytes: 1_048_576 });
  });
  assert.deepEqual(await step("Fresh lineage host"), ["Fresh lineage host\n\nNew plan"]);
});

test("runner params binds model values and refuses system-array reassignment", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = systemModel();
  const messages = systemMessages();
  const output = { system: ["Host"] };
  await shim.step(module.settings, SESSION, messages);
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  shim.params(paramsOf({ ...model }, messages));
  assert.throws(() => shim.params(paramsOf({ ...model, id: "different" }, messages)), systemRefused);
  output.system = ["Reassigned raw system"];
  assert.throws(() => shim.params(paramsOf(model, messages)), systemRefused);
});

test("runner tool steps bind params through the tail assistant's user link", async (t) => {
  for (const order of ["system-first", "messages-first"]) {
    const module = await shimModule(t);
    const shim = createShim();
    const model = systemModel();
    const user = systemMessages("current")[0];
    const assistant = msg("tool-step", { role: "assistant" });
    assistant.info.parentID = user.info.id;
    assistant.info.agent = "build";
    const messages = [msg("old-user"), user, assistant];
    const output = { system: ["Host"] };
    if (order === "messages-first") await shim.step(module.settings, SESSION, messages);
    await shim.system(module.settings, { sessionID: SESSION, model }, output);
    if (order === "system-first") await shim.step(module.settings, SESSION, messages);
    shim.params({ sessionID: SESSION, model, agent: "build", message: user.info });
    assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "build", message: messages[0].info }), systemRefused);
  }
});

test("runner title agent cannot bypass the barrier with a normal system", async (t) => {
  for (const order of ["system-first", "messages-first"]) {
    for (const earlierTitle of [false, true]) {
      const module = await shimModule(t);
      const shim = createShim();
      const model = systemModel();
      const messages = systemMessages();
      messages[0].info.agent = "title";
      if (earlierTitle) await shim.system(module.settings, { sessionID: SESSION, model }, { system: [STOCK_TITLE_PROMPT] });
      const output = { system: ["Normal host system"] };
      if (order === "messages-first") await shim.step(module.settings, SESSION, messages);
      await shim.system(module.settings, { sessionID: SESSION, model }, output);
      if (order === "system-first") await shim.step(module.settings, SESSION, messages);
      output.system.splice(0, output.system.length, "Normal host system");
      assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title", message: messages[0].info }), systemRefused);
    }
  }
});

test("runner title exemption is one-use, session-local and bound to unchanged content", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = systemModel();
  const output = { system: [STOCK_TITLE_PROMPT] };
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  assert.throws(() => shim.params({ sessionID: "ses_other", model, agent: "title" }), systemRefused);
  shim.params({ sessionID: SESSION, model, agent: "title" });
  assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title" }), systemRefused);
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  output.system[0] += "\nA later plugin changed the title";
  assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title" }), systemRefused);
  output.system[0] = STOCK_TITLE_PROMPT;
  assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title" }), systemRefused);
  await shim.system(module.settings, { sessionID: SESSION, model }, output);
  assert.throws(() => shim.params({ sessionID: SESSION, model: { ...model, id: "other" }, agent: "title" }), systemRefused);
  assert.equal(module.requests.length, 0, "title exemption fetched or froze a conversation prefix");
});

test("runner title params do not consume an interleaved conversation pass", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = systemModel();
  await shim.system(module.settings, { sessionID: SESSION, model }, { system: [STOCK_TITLE_PROMPT] });
  const messages = systemMessages();
  await shim.step(module.settings, SESSION, messages);
  await shim.system(module.settings, { sessionID: SESSION, model }, { system: ["Conversation host"] });
  shim.params(paramsOf(model, messages));
  shim.params({ sessionID: SESSION, model, agent: "title" });
  assert.throws(() => shim.params({ sessionID: SESSION, model, agent: "title" }), systemRefused);
});

test("runner output cap is the smaller of the session's cap and OpenCode's own limit", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = systemModel();
  const params = async (cap, own) => {
    if (cap === undefined) module.limits.delete(SESSION);
    else module.limits.set(SESSION, { max_output_tokens: cap });
    const messages = systemMessages();
    await shim.step(module.settings, SESSION, messages);
    await shim.system(module.settings, { sessionID: SESSION, model }, { system: ["Host"] });
    const output = { temperature: 0, maxOutputTokens: own, options: {} };
    shim.params(paramsOf(model, messages), output);
    return output.maxOutputTokens;
  };
  assert.equal(await params(300, 1024), 300, "the cap was not applied");
  assert.equal(await params(5000, 1024), 1024, "the cap raised the model's own limit");
  // A provider plugin may clear OpenCode's limit; the cap still holds.
  assert.equal(await params(300, undefined), 300);
  assert.equal(await params(undefined, 1024), 1024, "a session without a cap changed the limit");
});

test("runner final step refuses its tool calls with the never-executed result", async (t) => {
  // The same server answers the v2 admission (runner-managed) and the shim routes. A
  // runner-managed session's tool calls are decided by the plugin's local gate from
  // the record on the window's replies; none goes to the module's preflight.
  const module = await shimModule(t, {
    other: (request, response, body) => json(response, request.url === "/bridge/v2/observe"
      ? { protocol_version: 2, request_id: body.request_id, accepted: true }
      : { protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: true }),
  });
  const b = createBridge({ env: envFor(module.url), report: () => {} });
  t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } }));
  const call = async () => b.hooks["tool.execute.before"]({ sessionID: SESSION, tool: "bash", callID: "call_1" }, { args: { command: "true" } });
  const gates = () => module.requests.filter((r) => r.path === "/bridge/v2/hook").length;
  await b.hooks["experimental.chat.messages.transform"]({}, { messages: history(["m1"]) });
  await call();
  assert.equal(gates(), 0, "a runner-managed tool call asked the module's preflight");
  await module.pushLimits({ final_step: true });
  await b.hooks["experimental.chat.messages.transform"]({}, { messages: history(["m1", "m2"]) });
  // OpenCode calls tool.execute.before inside the tool's execute, before it runs: the
  // refusal there is the call's never-executed result, and no gate request is made.
  await assert.rejects(call(), { message: `${NOT_EXECUTED}: max_steps`, code: NOT_EXECUTED });
  assert.equal(gates(), 0, "a blocked call asked the module's preflight");
  // A later step without the flag lets tools run again.
  await module.pushLimits({});
  await b.hooks["experimental.chat.messages.transform"]({}, { messages: history(["m1", "m2", "m3"]) });
  await call();
  assert.equal(gates(), 0);
  await b.idle();
});

test("runner system request carries the model's context window and output limit", async (t) => {
  const module = await shimModule(t);
  const shim = createShim();
  const model = { ...systemModel(), limit: { context: 200_000, output: 32_000 } };
  await shim.step(module.settings, SESSION, systemMessages());
  await shim.system(module.settings, { sessionID: SESSION, model }, { system: ["Host"] });
  const request = module.requests.find((r) => r.path === SYSTEM);
  assert.deepEqual(request.body.limits, { context: 200_000, output: 32_000 });
  await shim.system(module.settings, { sessionID: SESSION, model: systemModel() }, { system: ["Host"] });
  assert.deepEqual(module.requests.filter((r) => r.path === SYSTEM).at(-1).body.limits, {});
});

test("handshake step budget covers a ceiling hold longer than the base budget", async (t) => {
  for (const [stepBudget, held] of [[600, true], [undefined, false]]) {
    const module = await shimModule(t);
    module.setFault(async (request, response, body) => {
      const reply = { protocol_version: 3, request_id: body.request_id };
      if (request.url === HANDSHAKE) {
        const out = { ...reply, cursor: { last_mid: null, last_digest: null, view_version: 0 }, max_body_bytes: 1_048_576 };
        if (stepBudget !== undefined) out.step_budget_ms = stepBudget;
        return json(response, out);
      }
      // The module holds the step at the ceiling before it answers.
      await new Promise((resolve) => setTimeout(resolve, 250));
      const last = body.messages.at(-1);
      return json(response, { ...reply, accepted: true, cursor: { last_mid: last.id, last_digest: last.digest, view_version: 0 }, view: { view_version: 0, edits: [] } });
    });
    const shim = createShim({ budgetMs: 100 });
    const step = shim.step(module.settings, SESSION, history(["m1"]));
    if (held) await step;
    else await assert.rejects(step, refusal);
  }
});

test("a shim exchange turns off the runtime's own fetch timeout and keeps its deadline", async () => {
  const original = globalThis.fetch;
  const seen = [];
  globalThis.fetch = async (url, init) => {
    seen.push(init);
    const body = JSON.parse(init.body);
    return new Response(JSON.stringify({ protocol_version: 3, request_id: body.request_id }), { status: 200 });
  };
  try {
    const request = shimEnvelope("ses_timeout");
    const reply = await shimExchange({ origin: "http://127.0.0.1:1", token: "t" }, STEP, request, JSON.stringify(request), performance.now() + 5_000);
    assert.equal(reply.request_id, request.request_id);
    // Bun ends a fetch after 300 s unless `timeout` is false; a held step needs longer.
    assert.equal(seen[0].timeout, false);
    assert.ok(seen[0].signal instanceof AbortSignal, "the step's own deadline still aborts it");
  } finally {
    globalThis.fetch = original;
  }
});

test("an output edit of a failed call changes the string OpenCode sends the model as its result", () => {
  const failed = (state) => ({
    info: { id: "mf", role: "assistant", time: { created: 1, completed: 2 } },
    parts: [{ type: "tool", tool: "bash", callID: "c1", state: { input: {}, time: { start: 1, end: 2 }, ...state } }],
  });
  const view = compile(1, [
    { op: "prepend", mid: "mf", part: 0, text: "§7§ ", field: "output" },
    { op: "append", mid: "mf", part: 0, text: "\n\nreminder", field: "output" },
  ]);
  // A plain failure is sent as its error text.
  const plain = [failed({ status: "error", error: "command not found" })];
  apply(plain, view);
  assert.equal(plain[0].parts[0].state.error, "§7§ command not found\n\nreminder");
  // An interrupted call that produced output is sent as that output instead.
  const interrupted = [failed({ status: "error", error: "aborted", metadata: { interrupted: true, output: "partial" } })];
  apply(interrupted, view);
  assert.equal(interrupted[0].parts[0].state.metadata.output, "§7§ partial\n\nreminder");
  assert.equal(interrupted[0].parts[0].state.error, "aborted");
  // A completed call keeps editing its output.
  const done = [failed({ status: "completed", output: "listing" })];
  apply(done, view);
  assert.equal(done[0].parts[0].state.output, "§7§ listing\n\nreminder");
});

const windowInitial = (extra = {}) => ({ lineage: "lineage-1", first_ordinal: 0, cut: null, checkpoint: 0,
  acked: null, render_tags: true, tag_rendered: [], view: { view_version: 0, edits: [] }, ...extra });
function windowMessage(id) {
  return msg(id, { parts: [{ id: `${id}-text`, type: "text", text: `body ${id}` }, { id: `${id}-reason`, type: "reasoning", text: "thinking" }] });
}
const windowHistory = (ids) => ids.map(windowMessage);
function windowFixture(initial = windowInitial(), options = {}) {
  const cost = createCost(), reports = [], saved = [];
  cost.start();
  const window = createWindow({ initial, numberParts: windowNumbers, exposeModelText: windowExposeModelText, cost, resync: (report) => reports.push(report), persist: (value) => saved.push(value), ...options });
  let ordinal = initial.first_ordinal;
  const assigned = new Map(ordinalMap(initial.ordinals));
  const acknowledge = (batch) => {
    const rows = batch.messages.map(({ mid }) => {
      if (!assigned.has(mid)) assigned.set(mid, ordinal++);
      return { mid, ordinal: assigned.get(mid) };
    });
    window.acknowledge({ accepted: true, lineage: batch.lineage, assigned: rows });
  };
  return { window, cost, reports, saved, acknowledge };
}

test("window paints tool-result contract bytes in suffixes and prepared views", () => {
  const image = { mime: "image/png" }, pdf = { mime: "application/pdf" };
  for (const [name, output, attachments, expected, after, label] of [
    ["text_image_text", "first\nlater", [image], "§1§ first\nlater", "§2§ after"],
    ["image_text", "first", [image], "§1§ first", "§2§ after"],
    ["empty_text_then_text", "later", [], "§1§ later", "§2§ after"],
    ["image_empty_text", "", [image], "§1§ [image]", "§2§ after", "[image]"],
    ["pdf", "", [pdf], "§1§ [media]", "§2§ after", "[media]"],
    ["image_pdf", "", [image, pdf], "§1§ [media]", "§2§ after", "[media]"],
    ["empty_text", "", [], "", "§1§ after"],
    ["structured_only", undefined, [], undefined, "§1§ after"],
    ["json_text", '{"value":42}', [], '§1§ {"value":42}', "§2§ after"],
    ["missing_image_output", undefined, [image], "§1§ [image]", "§2§ after", "[image]"],
  ]) {
    const fixture = windowFixture();
    const seed = () => msg("seed", { text: "" });
    const raw = () => [seed(), msg("a1", { role: "assistant", parts: [
      { id: "tool", type: "tool", state: { status: "completed", output, attachments, metadata: { structured: { value: 42 } } } },
      { id: "after", type: "text", text: "after" },
    ] })];
    fixture.acknowledge(fixture.window.step([seed()]));
    for (const mode of ["suffix", "prepared view"]) {
      const messages = raw();
      fixture.acknowledge(fixture.window.step(messages));
      assert.equal(messages[1].parts[0].state.output, expected, `${name}: ${mode}`);
      assert.equal(messages[1].parts[1].text, after, `${name}: ${mode}`);
      assert.deepEqual(messages[1].parts[0].state.attachments, attachments);
      assert.deepEqual(messages[1].parts[0].state.metadata, { structured: { value: 42 } });
      if (mode === "suffix") fixture.window.push({ view: { view_version: 1, edits: label
        ? [{ op: "replace_text", mid: "a1", part: 0, field: "output", text: label }] : [] } });
    }
  }
});

function fakeWindowModule({ initial = windowInitial(), open } = {}) {
  let callbacks, connection;
  const batches = [], reports = [];
  const assigned = new Map();
  let ordinal = initial.first_ordinal;
  const connect = (_settings, _session, hooks) => {
    callbacks = hooks;
    connection = { open: open ?? (async () => initial), enqueue(batch) { batches.push(batch); }, resync(report) { reports.push(report); }, close() {} };
    return connection;
  };
  const acknowledge = () => {
    const rows = batches.at(-1).messages.map(({ mid }) => {
      if (!assigned.has(mid)) assigned.set(mid, ordinal++);
      return { mid, ordinal: assigned.get(mid) };
    });
    callbacks.acknowledge({ accepted: true, lineage: initial.lineage, assigned: rows });
  };
  return { connect, batches, reports, acknowledge, push: (change) => callbacks.push(change) };
}

test("window matches a from-scratch render over 1000 steps with random deltas", () => {
  const fixture = windowFixture();
  let seed = 4781, serial = 0, version = 0;
  const random = () => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return seed; };
  const ids = [];
  let dropped = 0, replaced = false;
  for (let step = 0; step < 1000; step++) {
    for (let delta = random() % 4; delta >= 0; delta--) ids.push(`m${serial++}`);
    if (step > 0 && step % 23 === 0) {
      dropped = random() % (ids.length - 1);
      replaced = random() % 2 === 0;
      fixture.window.push({ view: { view_version: ++version, edits: [{ op: replaced ? "replace" : "drop", from: 0, to: dropped,
        ...(replaced ? { messages: [windowMessage("head")] } : {}) }] } });
    }
    const messages = windowHistory(ids), originalArray = messages;
    const batch = fixture.window.step(messages);
    const expectedIds = [...(replaced ? ["head"] : []), ...ids.slice(dropped)];
    const expected = windowHistory(expectedIds);
    expected.forEach((message) => {
      // Each fixture message has one counted part. Views cannot change its raw index.
      if (message.info.id !== "head") message.parts[0].text = `§${ids.indexOf(message.info.id) + 1}§ ${message.parts[0].text}`;
    });
    assert.equal(messages, originalArray);
    assert.equal(JSON.stringify(messages), JSON.stringify(expected), `step ${step}`);
    fixture.acknowledge(batch);
  }
});

test("a watched view swaps at the next step only and renders off the step", () => {
  const { window, cost, acknowledge } = windowFixture();
  const first = windowHistory(["m0", "m1"]);
  acknowledge(window.step(first));
  const oldPrefix = window.prefix;
  window.push({ view: { view_version: 1, edits: [{ op: "replace", from: 0, to: 1, messages: [windowMessage("summary")] }] } });
  assert.equal(window.prefix, oldPrefix);
  assert.equal(window.view.view_version, 0);
  assert.equal(cost.snapshot().prefixRenders, 2, "watch must prepare the prefix before a step");
  const next = windowHistory(["m0", "m1", "m2"]);
  window.step(next);
  assert.deepEqual(next.map((message) => message.info.id), ["summary", "m1", "m2"]);
  assert.equal(window.view.view_version, 1);
  assert.equal(cost.snapshot().prefixRenders, 2);
});

test("window_check_catches_a_changed_last_part", () => {
  const { window, reports, acknowledge } = windowFixture();
  acknowledge(window.step(windowHistory(["m0", "m1"])));
  const changed = windowHistory(["m0", "m1"]);
  changed[1].parts.at(-1).id = "different-part-with-the-same-model-digest";
  const before = digest(windowMessage("m1"));
  assert.equal(digest(changed[1]), before, "only the part-id check can catch this change");
  window.step(changed);
  assert.equal(reports.length, 1);
  assert.equal(reports[0].reason, "last_part");
});

test("removal_event_below_cursor_forces_resync", () => {
  const { window, reports, acknowledge } = windowFixture();
  acknowledge(window.step(windowHistory(["m0", "m1", "m2"])));
  window.remove("m0");
  const unchanged = windowHistory(["m0", "m1", "m2"]);
  window.step(unchanged);
  assert.equal(reports.length, 1);
  assert.equal(reports[0].reason, "removed");
  window.step(windowHistory(["m0", "m1", "m2"]));
  assert.equal(reports.length, 1, "one removal must not resync every later step");
});

for (const [name, change] of [
  ["window start", (messages) => { messages[0] = windowMessage("new-start"); }],
  ["cursor id", (messages) => { messages[1] = windowMessage("other"); }],
  ["cursor digest", (messages) => { messages[1].parts[0].text = "changed"; }],
]) {
  test(`one failed ${name} check reports exactly one resync`, () => {
    const { window, reports, acknowledge } = windowFixture();
    acknowledge(window.step(windowHistory(["m0", "m1"])));
    const changed = windowHistory(["m0", "m1"]);
    change(changed);
    const again = structuredClone(changed);
    window.step(changed);
    assert.equal(reports.length, 1);
    window.step(again);
    assert.equal(reports.length, 1);
  });
}

test("step_reads_only_new_messages", () => {
  const { window, cost, acknowledge } = windowFixture();
  const ids = Array.from({ length: 20000 }, (_, index) => `m${index}`);
  acknowledge(window.step(windowHistory(ids)));
  cost.start();
  const messages = windowHistory([...ids, "new0", "new1"]);
  const batch = window.step(messages);
  assert.ok(cost.snapshot().digested <= 1, `step digested ${cost.snapshot().digested} messages`);
  assert.ok(cost.snapshot().tagged <= 6, `step visited ${cost.snapshot().tagged} parts`);
  assert.deepEqual(batch.messages.map(({ mid }) => mid), ["new0", "new1"]);
  assert.equal(batch.messages[0].message.info.id, "new0");
});

test("prefix_rendered_once_per_view", () => {
  const { window, cost, acknowledge } = windowFixture();
  acknowledge(window.step(windowHistory(["m0", "m1"])));
  const first = window.prefix[0];
  const ids = ["m0", "m1"];
  for (let step = 0; step < 20; step++) {
    ids.push(`m${step + 2}`);
    acknowledge(window.step(windowHistory(ids)));
  }
  assert.equal(cost.snapshot().prefixRenders, 1);
  assert.equal(window.prefix[0], first, "steps must reuse cached rendered objects");
});

test("the native marker pair renders only the view head and a removed marker resyncs", () => {
  const marker = windowMessage("marker"), summary = windowMessage("native-summary");
  const initial = windowInitial({ first_ordinal: 9, cut: { mid: "marker", summary_mid: "native-summary", first_mid: "tail", digest: digest(marker) },
    ordinals: [{ from: 9, mids: ["tail"] }], view: { view_version: 1, edits: [{ op: "replace", from: 0, to: 9, messages: [windowMessage("history-head")] }] } });
  const { window, reports } = windowFixture(initial);
  const messages = [marker, summary, windowMessage("tail")];
  window.step(messages);
  assert.deepEqual(messages.map((message) => message.info.id), ["history-head", "tail"]);
  assert.equal(messages[0].parts[0].text, "body history-head");
  assert.equal(messages[1].parts[0].text, "§1§ body tail", "numbering starts at first_mid, not at the hidden marker");
  window.step(windowHistory(["tail"]));
  assert.equal(reports.length, 1, "a revert removing the marker must invalidate the window");
});

test("half-open ranges include empty inserts and do not consume their boundary message", () => {
  const { window } = windowFixture(windowInitial({ ordinals: [{ from: 0, mids: ["m0", "m1", "m2"] }],
    view: { view_version: 1, edits: [{ op: "replace", from: 1, to: 1, messages: [windowMessage("insert")] }, { op: "drop", from: 1, to: 2 }] } }));
  const messages = windowHistory(["m0", "m1", "m2"]);
  window.step(messages);
  assert.deepEqual(messages.map((message) => message.info.id), ["m0", "insert", "m2"]);
});

test("crash message and part edits also apply after the acknowledged cursor", () => {
  const { window, acknowledge } = windowFixture();
  acknowledge(window.step(windowHistory(["m0"])));
  window.push({ view: { view_version: 1, edits: [{ op: "remove_message", mid: "hidden" }, { op: "replace_text", mid: "new", part: 0, text: "recovered" }] } });
  for (let step = 0; step < 2; step++) {
    const messages = windowHistory(["m0", "hidden", "new"]);
    window.step(messages);
    assert.deepEqual(messages.map((message) => message.info.id), ["m0", "new"]);
    assert.equal(messages[1].parts[0].text, "§2§ recovered");
  }
});

test("replay after overflow returns only the current unacknowledged suffix by reference", () => {
  const { window, acknowledge } = windowFixture();
  const first = windowHistory(["m0", "m1"]);
  const references = [...first];
  const batch = window.step(first);
  window.acknowledge({ accepted: true, assigned: [{ mid: "m0", ordinal: 0 }] });
  const replay = batch.replay();
  assert.deepEqual(replay.messages.map(({ mid }) => mid), ["m1"]);
  assert.equal(replay.messages[0].message, references[1]);
  const next = windowHistory(["m0", "m1", "m2"]), newest = next[2], newestUnacknowledged = next[1];
  const latest = window.step(next);
  assert.deepEqual(batch.replay().messages.map(({ mid }) => mid), ["m1", "m2"]);
  assert.equal(batch.replay().messages[1].message, newest);
  assert.equal(batch.replay().messages[0].message, newestUnacknowledged);
  acknowledge({ ...latest, messages: latest.replay().messages });
  assert.deepEqual(batch.replay(), { messages: [], steps: [] });
});


test("persisted view renders before open answers and writes only on control changes", async (t) => {
  const scratch = resolve("target/scratch");
  const { mkdir } = await import("node:fs/promises");
  await mkdir(scratch, { recursive: true });
  const directory = await mkdtemp(resolve(scratch, "shim-persist-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const module = fakeWindowModule();
  const shim = createShim({ connect: module.connect, numberParts: windowNumbers, exposeModelText: windowExposeModelText, stateDirectory: directory });
  const raw = windowHistory(["m0", "m1"]);
  await shim.step({}, SESSION, raw);
  module.acknowledge();
  module.push({ view: { view_version: 1, edits: [{ op: "replace", from: 0, to: 1, messages: [windowMessage("persisted-head")] }] } });
  await shim.settled(SESSION);
  const storage = createPersistence(directory, SESSION);
  const text = await readFile(storage.path, "utf8"), original = await stat(storage.path);
  assert.equal(original.mode & 0o777, 0o600);
  assert.equal((await stat(directory)).mode & 0o777, 0o700);
  assert.deepEqual(JSON.parse(text).ordinals, [{ from: 0, mids: ["m0", "m1"] }]);
  assert.equal(Object.hasOwn(JSON.parse(text), "acked"), false, "no per-step cursor belongs in the file");
  for (let index = 0; index < 3; index++) {
    await shim.step({}, SESSION, windowHistory(["m0", "m1", ...Array.from({ length: index + 1 }, (_, n) => `m${n + 2}`)]));
    module.acknowledge();
  }
  await shim.settled(SESSION);
  assert.equal(await readFile(storage.path, "utf8"), text);
  assert.equal((await stat(storage.path)).mtimeMs, original.mtimeMs, "steps and acks must not write persistence");
  let answer;
  const restartedModule = fakeWindowModule({ open: () => new Promise((resolve) => { answer = resolve; }) });
  const restarted = createShim({ connect: restartedModule.connect, numberParts: windowNumbers, exposeModelText: windowExposeModelText, stateDirectory: directory });
  const messages = windowHistory(["m0", "m1", "m2"]);
  await restarted.step({}, SESSION, messages);
  assert.deepEqual(messages.map((message) => message.info.id), ["persisted-head", "m1", "m2"]);
  assert.equal(messages[0].parts[0].text, "body persisted-head");
  assert.deepEqual(restartedModule.batches.at(-1).messages.map(({ mid }) => mid), ["m2"]);
  answer(windowInitial({ view: JSON.parse(text).view }));
  await restarted.settled(SESSION);
});

test("a_restored_diagnostic_window_waits_for_fresh_capture_controls", {timeout:10000}, async (t) => {
  const scratch=resolve("target/scratch");
  const {mkdir}=await import("node:fs/promises");
  await mkdir(scratch,{recursive:true});
  const directory=await mkdtemp(resolve(scratch,"shim-capture-"));
  t.after(()=>rm(directory,{recursive:true,force:true}));
  const module=fakeWindowModule({initial:windowInitial({capture_steps:true,capture_source:"old-process-token"})});
  const first=createShim({connect:module.connect,numberParts:windowNumbers,exposeModelText:windowExposeModelText,stateDirectory:directory});
  await first.step({},SESSION,windowHistory(["m0"]));
  await first.settled(SESSION);
  const saved=JSON.parse(await readFile(createPersistence(directory,SESSION).path,"utf8"));
  assert.equal(saved.capture_steps,true);
  assert.equal(Object.hasOwn(saved,"capture_source"),false,"a runtime renderer token must not survive a restart");
  let answer,markOpened;
  const opened=new Promise((resolve)=>{markOpened=resolve;});
  const restartedModule=fakeWindowModule({open:()=>new Promise((resolve)=>{answer=resolve;markOpened();})});
  const restarted=createShim({connect:restartedModule.connect,numberParts:windowNumbers,exposeModelText:windowExposeModelText,stateDirectory:directory});
  const sending=restarted.step({},SESSION,windowHistory(["m0","m1"]));
  await opened;
  await new Promise(setImmediate);
  assert.equal(restartedModule.batches.length,0,"a model step escaped before capture bootstrap");
  answer(windowInitial({capture_steps:true,capture_source:"fresh-process-token"}));
  await sending;
  const trace=restartedModule.batches.at(-1).steps[0].model_input;
  assert.equal(trace.source,"fresh-process-token");
  assert.ok(trace.messages.some((message)=>message.info.id==="m1"));
  await restarted.settled(SESSION);
});

test("idle keeps the window prefix and removal events reach its check", async () => {
  const module = fakeWindowModule(), cost = createCost();
  cost.start();
  const shim = createShim({ connect: module.connect, numberParts: windowNumbers, cost });
  const first = windowHistory(["m0", "m1"]);
  await shim.step({}, SESSION, first);
  module.acknowledge();
  const rendered = first[0];
  for (const type of ["session.idle", "session.status"]) {
    shim.event({ type, properties: { status: { type: "idle" } } }, SESSION);
    const next = windowHistory(["m0", "m1"]);
    await shim.step({}, SESSION, next);
    assert.equal(next[0], rendered);
  }
  assert.equal(cost.snapshot().prefixRenders, 1);
  for (const type of ["message.removed", "message.part.removed"]) {
    shim.event({ type, properties: { messageID: "m0" } }, SESSION);
    await shim.step({}, SESSION, windowHistory(["m0", "m1"]));
  }
  assert.equal(module.reports.length, 2);
  shim.event({ type: "session.deleted" }, SESSION);
  assert.equal(shim.cached(SESSION), null);
});

test("ordinal ranges preserve gaps without repeating ordinals per message", () => {
  const map = new Map([["a", 10], ["b", 11], ["c", 15]]);
  assert.deepEqual(ordinalRanges(map), [{ from: 10, mids: ["a", "b"] }, { from: 15, mids: ["c"] }]);
  assert.deepEqual(ordinalMap(ordinalRanges(map)), map);
  assert.throws(() => ordinalMap([{ from: 2, mids: ["a", "a"] }]));
});


test("a pushed lineage and cut prepare the smaller window before the next step", () => {
  const fixture = windowFixture();
  fixture.acknowledge(fixture.window.step(windowHistory(["old", "marker", "native-summary", "tail"])));
  const oldPrefix = fixture.window.prefix;
  fixture.window.push({ lineage: "lineage-2", first_ordinal: 3, checkpoint: 40,
    cut: { mid: "marker", summary_mid: "native-summary", first_mid: "tail", digest: digest(windowMessage("marker")) },
    view: { view_version: 2, edits: [{ op: "replace", from: 0, to: 3, messages: [windowMessage("head")] }] } });
  assert.equal(fixture.window.prefix, oldPrefix);
  const renders = fixture.cost.snapshot().prefixRenders;
  const messages = windowHistory(["marker", "native-summary", "tail", "new"]);
  fixture.window.step(messages);
  assert.deepEqual(messages.map((message) => message.info.id), ["head", "tail", "new"]);
  assert.equal(messages[0].parts[0].text, "body head");
  assert.equal(messages[1].parts[0].text, "§41§ body tail");
  assert.equal(fixture.cost.snapshot().prefixRenders, renders, "the cut must not render inside the next hook");
  assert.equal(fixture.reports.length, 0, "an announced cut is not a resync");
});

test("open cursor reconstructs ordinals with one window check and unfinished messages remain unacknowledged", () => {
  const cursorMessage = windowMessage("m1");
  const initial = windowInitial({ first_ordinal: 20, acked: { mid: "m1", ordinal: 21, last_part_id: cursorMessage.parts.at(-1).id, last_digest: digest(cursorMessage) } });
  const { window } = windowFixture(initial);
  const pending = windowMessage("unfinished");
  pending.info.role = "assistant";
  const messages = [...windowHistory(["m0", "m1"]), pending];
  const batch = window.step(messages);
  assert.deepEqual(batch.messages, []);
  assert.equal(window.acked.mid, "m1");
  assert.deepEqual(window.snapshot().ordinals, [{ from: 20, mids: ["m0", "m1"] }]);
  assert.equal(messages.at(-1).parts[0].text, "§3§ body unfinished");
});


test("replacement of the first ordinal retains the numbering anchor id", () => {
  const { window } = windowFixture(windowInitial({ first_ordinal: 9, checkpoint: 40,
    cut: { mid: "marker", summary_mid: "native-summary", first_mid: "tail", digest: digest(windowMessage("marker")) },
    ordinals: [{ from: 9, mids: ["tail"] }], view: { view_version: 1, edits: [{ op: "replace", from: 9, to: 10, messages: [msg("tail", { parts: [{ id: "replacement-part", type: "text", text: "replacement" }] })] }] } }));
  const messages = windowHistory(["marker", "native-summary", "tail", "new"]);
  window.step(messages);
  assert.deepEqual(messages.map((message) => message.info.id), ["tail", "new"]);
  assert.equal(messages[0].parts[0].text, "replacement");
  assert.equal(messages[1].parts[0].text, "§42§ body new");
});

test("a view may replace the raw numbering anchor without renumbering or resync", async () => {
  const module = fakeWindowModule({ initial: windowInitial({ first_ordinal: 9, checkpoint: 40,
    cut: { mid: "marker", summary_mid: "native-summary", first_mid: "tail", digest: digest(windowMessage("marker")) },
    ordinals: [{ from: 9, mids: ["tail"] }] }) });
  const shim = createShim({ connect: module.connect, numberParts: windowNumbers });
  await shim.step({}, SESSION, windowHistory(["marker", "native-summary", "tail"]));
  module.push({ view: { view_version: 1, edits: [{ op: "replace", from: 9, to: 10, messages: [windowMessage("wrong-id")] }] } });
  const raw = windowHistory(["marker", "native-summary", "tail", "next"]);
  await shim.step({}, SESSION, raw);
  assert.deepEqual(raw.map((message)=>message.info.id),["wrong-id","next"]);
  assert.equal(raw[0].parts[0].text,"body wrong-id");
  assert.equal(raw[1].parts[0].text,"§42§ body next");
  assert.equal(module.reports.length,0);
});

test("a missing anchor in the raw window still refuses by name", async () => {
  const module=fakeWindowModule({initial:windowInitial({first_ordinal:9,checkpoint:40,cut:{mid:"marker",summary_mid:"native-summary",first_mid:"absent",digest:digest(windowMessage("marker"))}})});
  const shim=createShim({connect:module.connect,numberParts:windowNumbers});
  const raw=windowHistory(["marker","native-summary","tail"]), snapshot=JSON.stringify(raw);
  await assert.rejects(shim.step({},SESSION,raw),{reason:REFUSAL_REASON,detail:"cut_missing"});
  assert.equal(JSON.stringify(raw),snapshot);
  assert.equal(module.reports.length,1);
  assert.equal(module.reports[0].reason,"cut_missing");
});


test("unacknowledged_messages_are_enqueued_once_without_acks", async () => {
  const module = fakeWindowModule();
  const shim = createShim({ connect: module.connect, numberParts: windowNumbers });
  const ids = ["initial0", "initial1"];
  for (let step = 0; step < 100; step++) {
    ids.push(`new${step}`);
    await shim.step({}, SESSION, windowHistory(ids));
  }
  const enqueued = module.batches.flatMap((batch) => batch.messages.map(({ mid }) => mid));
  assert.deepEqual(enqueued, ids, "normal enqueue must not resend the outstanding backlog");
  assert.equal(module.batches[0].messages.length, 3, "later steps must not grow an earlier batch");
  assert.deepEqual(module.batches.at(-1).replay().messages.map(({ mid }) => mid), ids);
});

test("a resync enqueues the whole unacknowledged window once again", () => {
  const { window } = windowFixture();
  const initial = window.step(windowHistory(["m0", "m1"]));
  const delta = window.step(windowHistory(["m0", "m1", "m2"]));
  assert.deepEqual(delta.messages.map(({ mid }) => mid), ["m2"]);
  assert.deepEqual(initial.messages.map(({ mid }) => mid), ["m0", "m1"]);
  window.remove("m0");
  const rebuilt = window.step(windowHistory(["m0", "m1", "m2"]));
  assert.deepEqual(rebuilt.messages.map(({ mid }) => mid), ["m0", "m1", "m2"]);
  assert.deepEqual(window.step(windowHistory(["m0", "m1", "m2"])).messages, []);
});

test("a tags-off session leaves its own model text unchanged", async () => {
  const module = fakeWindowModule({ initial: windowInitial({ render_tags: false }) });
  const shim = createShim({ connect: module.connect, numberParts: windowNumbers, exposeModelText: windowExposeModelText });
  const messages = windowHistory(["m0", "m1"]);
  messages[0].parts[0].text = "§12§ literal model text";
  messages[1].parts[0].text = "another body";
  const expected = structuredClone(messages);
  await shim.step({}, SESSION, messages);
  assert.deepEqual(messages, expected);
  assert.ok(module.batches[0].messages.every(({ tags }) => tags.length === 0));
});

test("mixed_tag_bits_drive_cleaning_not_numbering", () => {
  const numbered = [];
  const numberParts = (checkpoint, cutMid, parts) => {
    const numbers = windowNumbers(checkpoint, cutMid, parts);
    if (parts.length) numbered.push({ bits: parts.map((part) => part.tagRendered), numbers });
    return numbers;
  };
  const { window } = windowFixture(windowInitial({ checkpoint: 10, tag_rendered: [["old-off", false], ["old-on", true]] }),
    { numberParts, exposeModelText: windowExposeModelText });
  const messages = windowHistory(["old-off", "old-on"]);
  messages[0].parts[0].text = "§91§ old off";
  messages[1].parts[0].text = "§92§ old on";
  window.step(messages);
  assert.deepEqual(numbered[0], { bits: [false, false, true, true], numbers: [11, null, 12, null] });
  assert.equal(messages[0].parts[0].text, "§11§ §91§ old off");
  assert.equal(messages[1].parts[0].text, "§12§ old on");
});

test("tags_disabled_never_add_prefixes_but_keep_historical_cleaning", () => {
  const numbered = [];
  const { window } = windowFixture(windowInitial({ render_tags: false, tag_rendered: [["old-on", true], ["old-off", false]] }), {
    exposeModelText: windowExposeModelText,
    numberParts(checkpoint, cutMid, parts) {
      const numbers = windowNumbers(checkpoint, cutMid, parts);
      if (parts.length) numbered.push(numbers);
      return numbers;
    },
  });
  const messages = windowHistory(["old-on", "old-off"]);
  messages[0].parts[0].text = "§71§ from tagged run";
  messages[1].parts[0].text = "§72§ from untagged run";
  const batch = window.step(messages);
  assert.equal(messages[0].parts[0].text, "from tagged run");
  assert.equal(messages[1].parts[0].text, "§72§ from untagged run");
  assert.deepEqual(numbered[0], [1, null, 2, null]);
  assert.ok(batch.messages.every(({ tags }) => tags.length === 0));
});

test("tag_bits_stay_frozen_when_session_policy_changes", () => {
  const fixture = windowFixture(windowInitial(), { exposeModelText: windowExposeModelText });
  const messages = () => {
    const raw = windowHistory(["old-on", "new-off"]);
    raw[0].parts[0].text = "§71§ old";
    raw[1].parts[0].text = "§72§ new";
    return raw;
  };
  fixture.window.step(messages().slice(0, 1));
  fixture.window.push({ render_tags: false });
  const next = messages();
  fixture.window.step(next);
  assert.equal(next[0].parts[0].text, "old", "the earlier writer's text must still be cleaned");
  assert.equal(next[1].parts[0].text, "§72§ new", "the later writer's literal text must remain");
  fixture.window.remove("old-on");
  const rebuilt = messages();
  fixture.window.step(rebuilt);
  assert.deepEqual(rebuilt, next, "a resync must not change a previously frozen bit");
  assert.equal(fixture.saved.length, 0, "policy changes and steps alone must not write persistence");
  fixture.window.push({ view: { view_version: 1, edits: [] } });
  assert.deepEqual(fixture.saved[0].tag_rendered, [["old-on", true], ["new-off", false]]);
  const restored = createWindow({ initial: fixture.saved[0], numberParts: windowNumbers, exposeModelText: windowExposeModelText });
  const afterRestart = messages();
  restored.step(afterRestart);
  assert.deepEqual(afterRestart, next, "a saved view must retain the historical cleaning policy");
});

test("an unfinished message freezes its cleaning bit on first sight", () => {
  const { window } = windowFixture(windowInitial(), { exposeModelText: windowExposeModelText });
  const messages = () => {
    const raw = windowHistory(["user", "stream"]);
    raw[1].info.role = "assistant";
    raw[1].parts[0].text = "§71§ streaming";
    return raw;
  };
  window.step(messages());
  window.push({ render_tags: false });
  const next = messages();
  window.step(next);
  assert.equal(next[1].parts[0].text, "streaming");
  assert.deepEqual(window.snapshot().tag_rendered, [["user", true], ["stream", true]]);
});

test("crash edits remove messages and parts in cached prefixes, suffixes and replacement bodies", () => {
  const edits = [
    { op: "remove_message", mid: "m0" },
    { op: "remove_message", mid: "m2" },
    { op: "remove_part", mid: "m1", part: 1 },
    { op: "replace_part", mid: "m3", part: 0, value: { id: "recovered", type: "text", text: "sealed" } },
  ];
  const legacy = windowHistory(["m0", "m1", "m2", "m3"]);
  apply(legacy, compile(9, edits));
  assert.deepEqual(legacy.map((m) => [m.info.id, m.parts.map((p) => p.id)]), [
    ["m1", ["m1-text"]], ["m3", ["recovered", "m3-reason"]],
  ]);
  const { window, acknowledge } = windowFixture(windowInitial({ view: {view_version: 9, edits} }));
  acknowledge(window.step(windowHistory(["m0", "m1"])));
  for (let step = 0; step < 3; step++) {
    const messages = windowHistory(["m0", "m1", "m2", "m3"]);
    acknowledge(window.step(messages));
    assert.deepEqual(messages.map((m) => [m.info.id, m.parts.map((p) => p.id)]), [
      ["m1", ["m1-text"]], ["m3", ["recovered", "m3-reason"]],
    ]);
    assert.equal(messages[1].parts[0].text, "§2§ sealed");
  }
  window.push({view: { view_version: 10, edits: [
    // Hidden messages never enter a batch, so the first retained message owns
    // ordinal zero. Replace that entry without consuming the next retained one.
    { op: "replace", from: 0, to: 1, messages: windowHistory(["m0", "m1"]) }, ...edits,
  ] }});
  const messages = windowHistory(["m0", "m1", "m2", "m3"]);
  window.step(messages);
  assert.deepEqual(messages.map((m) => [m.info.id, m.parts.map((p) => p.id)]), [
    ["m1", ["m1-text"]], ["m3", ["recovered", "m3-reason"]],
  ]);
});


test("v4 initial open accepts absent or null caps and a false final-step default", async (t) => {
  for (const limits of [{ final_step: false }, { max_output_tokens: null, final_step: false }]) {
    const queued = [];
    const shim = createShim({ connect: () => ({
      open: async () => ({ ...windowInitial(), render_tags: false, limits }),
      enqueue: (batch) => queued.push(batch), resync() {}, close() {},
      ride: async () => ({ nothing: true }),
    }) });
    t.after(() => shim.forget(SESSION));
    await shim.step({}, SESSION, history(["m1"]));
    assert.equal(queued.length, 1, "the first model input was refused");
    assert.equal(shim.toolRefusal(SESSION), null);
  }
});
