// Fork answers in the plugin (fork.ts, and `forkBase` and `renderFork` in index.ts): a
// fork's model request is the request its head had sent when the fork was prepared, as
// the plugin kept it, the head's finished answer to it, and the fork's own messages.
import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdirSync, mkdtempSync, readdirSync, utimesSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BASE_FILE_KEPT_MS, branchMessages, createBaseFiles, forkQuestionMessages, forkSuffix, forkToolResults, notCarriedByJson } from "../fork.ts";
import type { BaseFiles } from "../fork.ts";
import type { HostContext, ModelRef, SessionContext, StoredRow, ToolCallEvent } from "../host.ts";
import { createThalamus } from "../index.ts";
import type { Message } from "../render.ts";
import { restoreRow } from "../restore.ts";
import { REQUESTS_KEPT } from "../stitch.ts";
import type { ModuleCall } from "../wire.ts";
import { fake, offeredEvent } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

const model = fake<ModelRef>({ providerID: "probe", id: "probe" });
const schema = { type: "object", properties: { path: { type: "string" } } };
const surface = {
  managed: true,
  generation: 1,
  system_text: "You are the plan's agent.",
  tools: [{ name: "board", description: "The board.", input_schema: schema }],
  limits: { max_output_tokens: 512, final_step: false },
};

// The head's stored rows, oldest first, as OpenCode's HTTP API serves them.
const headRows = (): StoredRow[] => fake<StoredRow[]>([
  { id: "msg_u1", type: "user", text: "First turn." },
  { id: "msg_a1", type: "assistant", model, content: [{ type: "text", text: "First answer." }] },
  { id: "msg_u2", type: "user", text: "Second turn." },
]);

// A plugin context whose `session.context` answers each session's own rows.
function context(rows: Record<string, unknown[]>) {
  return fake<HostContext>({
    session: { async hook() { return { dispose: async () => {} }; }, async context({ sessionID }: { sessionID: string }) { return rows[sessionID] ?? []; } },
    permission: { async hook() { return { dispose: async () => {} }; } },
    tool: { async hook() { return { dispose: async () => {} }; }, async transform() { return { dispose: async () => {} }; }, async reload() {} },
  });
}

function module(routes: Record<string, unknown>) {
  const calls: Recorded[] = [];
  return {
    calls,
    call: fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
      calls.push({ path, body });
      const answer = routes[path];
      return typeof answer === "function" ? (answer as (body: Record<string, unknown>) => unknown)(body) : answer;
    }),
  };
}

// A model request of `session` carrying `messages`, offered the plan's tool, as OpenCode
// hands it to the `context` hook.
const request = (session: string, messages: readonly Message[]) => fake<SessionContext>(offeredEvent({
  sessionID: session,
  model,
  system: [{ type: "text", text: "OpenCode's own prompt" }],
  messages,
  options: { maxTokens: 1024 },
  tools: { board: { description: "OpenCode's", input: {} } },
}));

// The head's request as OpenCode builds it from its rows.
const built = (rows: readonly StoredRow[]) => rows.flatMap((row) => restoreRow(row, model));

// A plugin that has sent the head's request, and so keeps it. The request is kept once
// the hook has returned, which the wait lets happen.
async function servedHead(rows: StoredRow[] = headRows(), handed: readonly Message[] = built(rows), baseFiles?: BaseFiles) {
  const answers: Record<string, unknown> = { "/oc2/surface": surface, "/oc2/step/rendered": {}, "/oc2/step/refused": {} };
  const endpoint = module(answers);
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text, baseFiles });
  const head = request("ses_head", handed);
  await thalamus.context(context({ ses_head: rows }), head);
  await settle();
  // Ask `question` of the fork in its child session, the head's stored rows being
  // `stored`. A step that doesn't say when the fork was prepared was prepared now.
  const ask = async (step: Record<string, unknown>, stored: unknown[], messages: readonly Message[]) => {
    answers["/oc2/surface"] = { managed: true, fork: { id: "fork_1", head: "ses_head", branch: [], based_at_ms: Date.now(), ...step } };
    const fork = request("ses_forkx", messages);
    await thalamus.context(context({ ses_head: stored }), fork);
    return fork;
  };
  // The head sends another request: `more` after the messages of its last one.
  let sent = handed;
  const runOn = async (stored: StoredRow[], more: readonly Message[]) => {
    answers["/oc2/surface"] = surface;
    sent = [...sent, ...more];
    const next = request("ses_head", sent);
    await thalamus.context(context({ ses_head: stored }), next);
    await settle();
    return next;
  };
  return { thalamus, endpoint, head, ask, runOn };
}

// A request is kept once its hook has returned, and is stamped with the clock then; the
// wait lets that happen and puts the next reading of the clock after it.
const settle = () => new Promise((resolve) => setTimeout(resolve, 5));

// The head's answer to its last request, as OpenCode stores it and as it hands it over.
const answerRow = (extra: Record<string, unknown> = {}) => fake<StoredRow>({
  id: "msg_a2", type: "assistant", model, content: [{ type: "text", text: "Second answer." }], time: { created: 1, completed: 2 }, ...extra,
});
const answerMessage: Message = { id: "msg_a2", role: "assistant", content: [{ type: "text", text: "Second answer." }] };
const question = (id: string, text: string): Message => ({ id, role: "user", content: [{ type: "text", text }] });
const ids = (messages: readonly Message[]) => messages.map((message) => message.id);

test("a fork continuation preserves the effort and call while refusing an invented tool normally", () => {
  const asked = question("msg_q", "Question?");
  const call: Message = { id: "msg_answer", role: "assistant", content: [
    { type: "tool-call", id: "call_unknown", name: "invented", input: {} },
  ] };
  const nativeResult: Message = { role: "tool", content: [
    { type: "tool-result", id: "call_unknown", name: "invented", result: { type: "error", value: "not found" } },
  ] };
  const handed = [asked, call, nativeResult];
  const own = forkQuestionMessages(handed, new Set(["msg_q"]), "msg_q", { effort: "low", previous: "high" }, "Frame");
  assert.deepEqual(own, [
    { role: "system", content: [{ type: "effort", effort: "low", previous: "high" }] },
    question("msg_q", "Frame\n\nQuestion?"),
  ]);
  const suffix = forkToolResults(forkSuffix(handed, "msg_q", "Answer now."), { board: {} });
  assert.equal(suffix[0], call);
  assert.deepEqual(suffix[1], { role: "tool", content: [
    { type: "tool-result", id: "call_unknown", name: "invented", result: { type: "text", value: "This tool isn't available on a quick question." } },
  ] });
  assert.deepEqual(suffix[2], { role: "user", content: [{ type: "text", text: "Answer now." }] });
  assert.deepEqual(handed[0], question("msg_q", "Question?"));
});

test("a fork's request is the head's kept request, its finished answer, then the fork's own messages", async () => {
  const { thalamus, head, ask } = await servedHead();
  const stored = [...headRows(), answerRow(), fake<StoredRow>({ id: "msg_idle", type: "idle" })];
  const earlier: Message[] = [
    question("msg_q1", "First question?"),
    { id: "msg_f1", role: "assistant", content: [{ type: "text", text: "First fork answer." }] },
    // A failed question the branch leaves out.
    question("msg_qx", "FAILED"),
  ];
  const fork = await ask({ at: "msg_a2", question: "msg_q1" }, stored, [question("msg_q1", "First question?")]);
  assert.equal(JSON.stringify(fork.system), JSON.stringify(head.system));
  assert.equal(JSON.stringify(fork.tools), JSON.stringify(head.tools));
  // The head's messages go out as the same objects, so their bytes can't differ.
  head.messages.forEach((message, index) => assert.equal(fork.messages[index], message));
  // Compared as the JSON text that is sent: a member left undefined isn't in it.
  assert.equal(JSON.stringify(fork.messages.slice(head.messages.length)), JSON.stringify([answerMessage, question("msg_q1", "First question?")]));
  // No tool a fork's model asks for ever runs.
  assert.throws(() => thalamus.gate(fake<ToolCallEvent>({ sessionID: "ses_forkx", tool: "board" })), { code: "tool_not_selected" });

  // The head runs on. The fork's later question keeps the base it took.
  const moved = [...stored, fake<StoredRow>({ id: "msg_u3", type: "user", text: "Third turn." })];
  const later = await ask({ at: "msg_a2", branch: ["msg_q1", "msg_f1"], question: "msg_q2" }, moved, [...earlier, question("msg_q2", "Second question?")]);
  head.messages.forEach((message, index) => assert.equal(later.messages[index], message));
  assert.deepEqual(ids(later.messages.slice(head.messages.length)), ["msg_a2", "msg_q1", "msg_f1", "msg_q2"]);
});

test("an answer that isn't finished, failed or asks for a tool is left out of the base", async () => {
  for (const extra of [
    { time: { created: 1 } },
    { error: { type: "provider", message: "down" } },
    { content: [{ type: "tool", id: "call_1", name: "board", executed: false, state: { status: "completed", input: {}, content: [] } }] },
  ]) {
    const { head, ask } = await servedHead();
    const fork = await ask({ at: "msg_a2", question: "msg_q1" }, [...headRows(), answerRow(extra)], [question("msg_q1", "Q?")]);
    assert.deepEqual(ids(fork.messages), [...ids(head.messages), "msg_q1"]);
  }
});

test("an answer finished after the fork was prepared is left out of the base", async () => {
  const { head, ask } = await servedHead();
  const preparedAt = Date.now();
  const fork = await ask({ at: "msg_u2", based_at_ms: preparedAt, question: "msg_q1" },
    [...headRows(), answerRow({ time: { created: 1, completed: preparedAt + 60_000 } })], [question("msg_q1", "Q?")]);
  assert.deepEqual(ids(fork.messages), [...ids(head.messages), "msg_q1"]);
});

test("a head that ran on after the fork was prepared still gives the request it had sent then", async () => {
  const { head, ask, runOn } = await servedHead();
  const preparedAt = Date.now();
  await settle();
  const third = fake<StoredRow>({ id: "msg_u3", type: "user", text: "Third turn." });
  const stored = [...headRows(), answerRow(), third];
  const next = await runOn(stored, [answerMessage, { id: "msg_u3", role: "user", content: [{ type: "text", text: "Third turn." }] }]);
  // Prepared before the head's third turn: the base is the request of its second, the
  // same objects, and the head's answer to it. The third turn is not in it.
  const fork = await ask({ at: "msg_a2", based_at_ms: preparedAt, question: "msg_q1" }, stored, [question("msg_q1", "Q?")]);
  head.messages.forEach((message, index) => assert.equal(fork.messages[index], message));
  assert.deepEqual(ids(fork.messages.slice(head.messages.length)), ["msg_a2", "msg_q1"]);
  // The head's own third request starts with the same bytes as the fork's base.
  const base = fork.messages.slice(0, head.messages.length + 1);
  assert.equal(JSON.stringify(next.messages.slice(0, base.length)), JSON.stringify(base));
});

test("a fork prepared after the head's newest request is based on that one", async () => {
  const { ask, runOn } = await servedHead();
  const third = fake<StoredRow>({ id: "msg_u3", type: "user", text: "Third turn." });
  const stored = [...headRows(), answerRow(), third];
  const next = await runOn(stored, [answerMessage, { id: "msg_u3", role: "user", content: [{ type: "text", text: "Third turn." }] }]);
  const fork = await ask({ at: "msg_u3", question: "msg_q1" }, stored, [question("msg_q1", "Q?")]);
  next.messages.forEach((message, index) => assert.equal(fork.messages[index], message));
  assert.deepEqual(ids(fork.messages.slice(next.messages.length)), ["msg_q1"]);
});

test("a head whose request of that moment isn't kept, or whose messages are gone, gives no base", async () => {
  const refused = async (step: Record<string, unknown>, stored: unknown[], served = servedHead()) => {
    const { ask, endpoint } = await served;
    await assert.rejects(ask({ question: "msg_q1", ...step }, stored, [question("msg_q1", "Q?")]), { code: "fork_base_unavailable" });
    return endpoint.calls.findLast((call) => call.path === "/oc2/step/refused")!.body;
  };
  const whole = [...headRows(), answerRow()];
  // Prepared before the plugin had sent any request of the head.
  const report = await refused({ at: "msg_a2", based_at_ms: 1 }, whole);
  assert.equal(report.reason, "fork_base_unavailable");
  assert.match(String(report.detail), /isn't kept$/);
  // A fork record an earlier build wrote says no time.
  assert.match(String((await refused({ at: "msg_a2", based_at_ms: undefined }, whole)).detail), /isn't kept$/);
  // The head sent more requests since than are kept.
  const busy = (async () => {
    const served = await servedHead();
    const preparedAt = Date.now();
    await settle();
    const stored = [...whole];
    for (let turn = 0; turn < REQUESTS_KEPT; turn++) {
      stored.push(fake<StoredRow>({ id: `msg_n${turn}`, type: "user", text: "More." }));
      await served.runOn(stored, [{ id: `msg_n${turn}`, role: "user", content: [{ type: "text", text: "More." }] }]);
    }
    return { ...served, ask: (step: Record<string, unknown>, rows: unknown[], messages: readonly Message[]) => served.ask({ based_at_ms: preparedAt, ...step }, rows, messages) };
  })();
  assert.match(String((await refused({ at: "msg_a2" }, whole, busy)).detail), /isn't kept$/);
  // A revert removed the newest message the request carried.
  assert.match(String((await refused({ at: "msg_a1" }, headRows().slice(0, 2))).detail), /no longer stores/);
  // A revert removed the message the fork was prepared at.
  assert.match(String((await refused({ at: "msg_a2" }, headRows())).detail), /no longer stores/);
  // A plugin that never sent the head's request (a replaced server) keeps none, and the
  // module can't say what the head's last request was rendered from.
  assert.match(String((await refused({ at: "msg_a2" }, whole, freshPlugin({ managed: true, refused: "fork_base_unavailable" }))).detail), /can't be rebuilt \(fork_base_unavailable\)$/);
  // A fork that asked before and lost its base is not given another one.
  assert.match(String((await refused({ at: "msg_a2", branch: ["msg_q0"] }, whole)).detail), /no longer kept$/);
});

// A plugin that has sent no request of the head: a replaced server, or a directory
// OpenCode unloaded after an idle hour. `base` is what the module answers when asked what
// the head's last request was rendered from.
async function freshPlugin(base: unknown) {
  const answers: Record<string, unknown> = { "/oc2/step/refused": {} };
  const endpoint = module(answers);
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const ask = async (step: Record<string, unknown>, stored: unknown[], messages: readonly Message[]) => {
    const forked = { managed: true, fork: { id: "fork_1", head: "ses_head", branch: [], based_at_ms: Date.now(), ...step } };
    answers["/oc2/surface"] = (body: Record<string, unknown>) => (body.fork_base === true ? base : forked);
    const fork = request("ses_forkx", messages);
    await thalamus.context(context({ ses_head: stored }), fork);
    return fork;
  };
  return { thalamus, endpoint, head: request("ses_head", []), ask, runOn: async () => request("ses_head", []) };
}

test("a head no request is kept of gives the base its kept request would have given", async () => {
  const whole = [...headRows(), answerRow()];
  const asked = [question("msg_q1", "Q?")];
  // The head's request was sent by this plugin and is kept.
  const kept = await (await servedHead()).ask({ at: "msg_a2", question: "msg_q1" }, whole, asked);
  // Another plugin instance never saw the head: it asks the module once, for the fork's
  // child session, and renders the head's stored rows.
  const fresh = await freshPlugin(surface);
  const rebuilt = await fresh.ask({ at: "msg_a2", question: "msg_q1" }, whole, asked);
  assert.deepEqual(fresh.endpoint.calls.filter((call) => call.body.fork_base === true).map((call) => call.body),
    [{ session_id: "ses_forkx", fork_base: true, model: "probe", provider: "probe" }]);
  for (const part of ["system", "messages", "tools"] as const) {
    assert.equal(JSON.stringify(rebuilt[part]), JSON.stringify(kept[part]), part);
  }
  assert.deepEqual(ids(rebuilt.messages), ["msg_u1", "msg_a1", "msg_u2", "msg_a2", "msg_q1"]);
  // The fork's later questions use the base taken at its first one.
  const again = await fresh.ask({ at: "msg_a2", question: "msg_q2", branch: ["msg_q1"] }, [...whole, fake<StoredRow>({ id: "msg_u3", type: "user", text: "The head went on." })],
    [...asked, question("msg_q2", "And?")]);
  assert.deepEqual(ids(again.messages), ["msg_u1", "msg_a1", "msg_u2", "msg_a2", "msg_q1", "msg_q2"]);
  assert.equal(fresh.endpoint.calls.filter((call) => call.body.fork_base === true).length, 1);
});

test("a rebuilt base leaves out a last reply that isn't finished or asks for a tool, and rows stored after the fork was prepared", async () => {
  const asked = [question("msg_q1", "Q?")];
  for (const extra of [{ time: { created: 1 } }, { error: { name: "Aborted" } }, { content: [{ type: "tool", id: "call_1", name: "board", input: {}, state: { status: "completed", output: "ok" } }] }]) {
    const fresh = await freshPlugin(surface);
    const fork = await fresh.ask({ at: "msg_a2", question: "msg_q1" }, [...headRows(), answerRow(extra)], asked);
    assert.deepEqual(ids(fork.messages), ["msg_u1", "msg_a1", "msg_u2", "msg_q1"], JSON.stringify(extra));
  }
  // The fork was prepared at the head's prompt; what the head stored later stays out.
  const fresh = await freshPlugin(surface);
  const fork = await fresh.ask({ at: "msg_u2", question: "msg_q1" }, [...headRows(), answerRow()], asked);
  assert.deepEqual(ids(fork.messages), ["msg_u1", "msg_a1", "msg_u2", "msg_q1"]);
});

test("a fork keeps its base when the server is replaced: the new plugin reads it from its file", async () => {
  const dir = mkdtempSync(join(tmpdir(), "thalamus-fork-bases-"));
  const stored = [...headRows(), answerRow()];
  const { ask } = await servedHead(headRows(), built(headRows()), createBaseFiles(dir));
  const first = await ask({ at: "msg_a2", question: "msg_q1" }, stored, [question("msg_q1", "First question?")]);
  await settle();
  assert.deepEqual(readdirSync(dir), ["fork_1.json"]);

  // A new server's plugin: nothing in memory and no request of the head kept.
  const answers: Record<string, unknown> = { "/oc2/step/rendered": {}, "/oc2/step/refused": {} };
  const endpoint = module(answers);
  const again = (files: BaseFiles | undefined) => {
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text, baseFiles: files });
    answers["/oc2/surface"] = { managed: true, fork: { id: "fork_1", head: "ses_head", at: "msg_a2", based_at_ms: Date.now(), branch: ["msg_q1", "msg_f1"], question: "msg_q2" } };
    const fork = request("ses_forkx", [
      question("msg_q1", "First question?"),
      { id: "msg_f1", role: "assistant", content: [{ type: "text", text: "First fork answer." }] },
      question("msg_q2", "Second question?"),
    ]);
    return thalamus.context(context({ ses_head: stored }), fork).then(() => fork);
  };
  const later = await again(createBaseFiles(dir));
  // The same bytes as the fork's first request, then the fork's branch and new question.
  const base = first.messages.slice(0, -1);
  assert.equal(JSON.stringify(later.messages.slice(0, base.length)), JSON.stringify(base));
  assert.deepEqual(ids(later.messages.slice(base.length)), ["msg_q1", "msg_f1", "msg_q2"]);
  assert.equal(JSON.stringify(later.system), JSON.stringify(first.system));
  assert.equal(JSON.stringify(later.tools), JSON.stringify(first.tools));
  // Without the file the fork has no base, and is refused.
  await assert.rejects(again(undefined), { code: "fork_base_unavailable" });
  // A file past its time is let go when the next base is written.
  const old = (Date.now() - BASE_FILE_KEPT_MS - 60_000) / 1000;
  utimesSync(join(dir, "fork_1.json"), old, old);
  createBaseFiles(dir).save("fork_2", { head: { system: [], tools: {} }, messages: [], notes: undefined });
  assert.deepEqual(readdirSync(dir), ["fork_2.json"]);
});

test("a base is written only when JSON reads all of it back the same, and only under a fork's id", () => {
  class Part { type = "text"; text = "hi"; skipped = undefined; }
  assert.equal(notCarriedByJson({ a: [1, "two", null, { b: true }], c: undefined, d: new Part(), e: Object.create(null) }), undefined);
  for (const [value, why] of [
    [new Uint8Array([1]), /^base: a Uint8Array/], [new URL("https://example.invalid/"), /^base: a URL/],
    [{ at: new Date(0) }, /^base\.at: a Date/], [[1, undefined], /^base\[1\]: undefined in an array/],
    [{ n: Number.NaN }, /^base\.n: a number that isn't finite/], [{ f: () => 1 }, /^base\.f: a function/],
    [{ m: [new Map()] }, /^base\.m\[0\]: a Map/],
  ] as const) {
    assert.match(String(notCarriedByJson(value)), why);
  }
  const dir = mkdtempSync(join(tmpdir(), "thalamus-fork-bases-"));
  const files = createBaseFiles(dir);
  const base = { head: { system: [], tools: {} }, messages: [], notes: undefined };
  const errors: string[] = [];
  files.save("fork_bytes", { ...base, messages: [{ role: "user", content: [{ type: "file", data: new Uint8Array([1]) }] }] as never },
    (error) => errors.push((error as Error).message));
  assert.match(errors[0]!, /^fork fork_bytes's base is not written.*base\.messages\[0\]\.content\[0\]\.data: a Uint8Array/);
  files.save("../outside", base);
  assert.deepEqual(readdirSync(dir), []);
  assert.equal(files.load("../outside"), undefined);
  assert.equal(files.load("fork_none"), undefined);
  // A base that is there and can't be read isn't a missing one, which another would replace.
  mkdirSync(join(dir, "fork_blocked.json"));
  assert.throws(() => files.load("fork_blocked"), { code: "EISDIR" });
});

test("the answer is added in the order OpenCode hands a message, and the head's own request is left as it was", async () => {
  // The head's messages written out as real OpenCode 2.2.3 hands them to the hook (the
  // member order of the recorded requests in test/step-records).
  const rows = fake<StoredRow[]>([
    { id: "msg_u1", type: "user", text: "Run it." },
    { id: "msg_a1", type: "assistant", model, content: [
      { type: "tool", id: "call_1", name: "board", executed: false,
        state: { status: "completed", input: { path: "a" }, content: [{ type: "text", text: "done" }] } },
    ] },
  ]);
  const handed = fake<Message[]>([
    { id: "msg_u1", role: "user", content: [{ type: "text", text: "Run it." }], metadata: {} },
    { id: "msg_a1", role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "board", input: { path: "a" }, providerExecuted: false }] },
    { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "board", result: { type: "text", value: "done" }, providerExecuted: false }] },
  ]);
  const { thalamus, head, ask } = await servedHead(rows, handed);
  const sent = JSON.stringify(head.messages);
  const fork = await ask({ at: "msg_a2", question: "msg_q1" }, [...rows, answerRow()], [question("msg_q1", "What ran?")]);
  assert.equal(JSON.stringify(fork.messages.slice(0, head.messages.length)), sent);
  assert.equal(JSON.stringify(fork.messages.slice(head.messages.length)), JSON.stringify([answerMessage, question("msg_q1", "What ran?")]));
  // The head's next request, with its answer and a new prompt, starts with the fork's
  // base: what the fork's request wrote to the provider's cache, the head reads.
  const next = request("ses_head", [...handed, answerMessage, { id: "msg_u3", role: "user", content: [{ type: "text", text: "Next." }], metadata: {} }]);
  await thalamus.context(context({ ses_head: [...rows, answerRow(), fake<StoredRow>({ id: "msg_u3", type: "user", text: "Next." })] }), next);
  const base = fork.messages.slice(0, head.messages.length + 1);
  assert.equal(JSON.stringify(next.messages.slice(0, base.length)), JSON.stringify(base));
  // A row kept below a compaction marker keeps the order heads have already sent it in.
  const below = restoreRow(rows[1]!, model)
    .flatMap((message): unknown[] => (Array.isArray(message.content) ? message.content : []))
    .find((part) => (part as { type?: unknown }).type === "tool-result");
  assert.deepEqual(Object.keys(below as object), ["type", "id", "name", "providerExecuted", "providerMetadata", "result"]);
});

test("a fork's messages are those of its branch and its question, tool results with their call", () => {
  const messages = fake<Message[]>([
    { id: "q1", role: "user", content: [] },
    { id: "a1", role: "assistant", content: [] },
    { role: "tool", content: [] },
    { id: "qx", role: "user", content: [] },
    { role: "tool", content: [] },
    { id: "q2", role: "user", content: [] },
  ]);
  const kept = branchMessages(messages, new Set(["q1", "a1", "q2"]));
  assert.deepEqual(kept, [messages[0], messages[1], messages[2], messages[5]]);
});

test("a lowered fork question carries one effort marker right before it, and no other", () => {
  const switched = (effort: string, previous: string) => ({ role: "system", content: [{ type: "effort", effort, previous }] });
  const messages = fake<Message[]>([
    { id: "q1", role: "user", content: [] },
    { id: "a1", role: "assistant", content: [] },
    // OpenCode's own marker from the fork session's switch back to the head's variant.
    switched("high", "low"),
    { id: "q2", role: "user", content: [] },
  ]);
  const kept = new Set(["q1", "a1", "q2"]);
  const marker = { role: "system", content: [{ type: "effort", effort: "low", previous: "high" }] };
  assert.deepEqual(forkQuestionMessages(messages, kept, "q2", { effort: "low", previous: "high" }),
    [messages[0], messages[1], marker, messages[3]]);
  // Unlowered: OpenCode's own markers are left out, so an earlier lowering isn't carried.
  assert.deepEqual(forkQuestionMessages(messages, kept, "q2", undefined), [messages[0], messages[1], messages[3]]);
  // A question the request doesn't carry can't be lowered: the request is refused.
  assert.equal(forkQuestionMessages(messages, kept, "q9", { effort: "low", previous: "high" }), undefined);
});
