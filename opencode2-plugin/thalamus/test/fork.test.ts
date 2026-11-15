// Fork answers in the plugin (fork.ts, and `forkBase` and `renderFork` in index.ts): a
// fork's model request is the head's newest request as the plugin kept it, the head's
// finished answer to it, and the fork's own messages after them.
import assert from "node:assert/strict";
import { test } from "node:test";
import { branchMessages } from "../fork.ts";
import type { HostContext, ModelRef, SessionContext, StoredRow, ToolCallEvent } from "../host.ts";
import { createThalamus } from "../index.ts";
import type { Message } from "../render.ts";
import { restoreRow } from "../restore.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";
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
const request = (session: string, messages: readonly Message[]) => fake<SessionContext>({
  sessionID: session,
  model,
  system: [{ type: "text", text: "OpenCode's own prompt" }],
  messages,
  options: { maxTokens: 1024 },
  tools: { board: { description: "OpenCode's", input: {} } },
});

// The head's request as OpenCode builds it from its rows.
const built = (rows: readonly StoredRow[]) => rows.flatMap((row) => restoreRow(row, model));

// A plugin that has sent the head's request, and so keeps it. The request is kept once
// the hook has returned, which the wait lets happen.
async function servedHead(rows: StoredRow[] = headRows(), handed: readonly Message[] = built(rows)) {
  const answers: Record<string, unknown> = { "/oc2/surface": surface, "/oc2/step/rendered": {}, "/oc2/step/refused": {} };
  const endpoint = module(answers);
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const head = request("ses_head", handed);
  await thalamus.context(context({ ses_head: rows }), head);
  await new Promise((resolve) => setTimeout(resolve, 5));
  // Ask `question` of the fork in its child session, the head's stored rows being `stored`.
  const ask = async (step: Record<string, unknown>, stored: unknown[], messages: readonly Message[]) => {
    answers["/oc2/surface"] = { managed: true, fork: { id: "fork_1", head: "ses_head", branch: [], ...step } };
    const fork = request("ses_forkx", messages);
    await thalamus.context(context({ ses_head: stored }), fork);
    return fork;
  };
  return { thalamus, endpoint, head, ask };
}

// The head's answer to its last request, as OpenCode stores it and as it hands it over.
const answerRow = (extra: Record<string, unknown> = {}) => fake<StoredRow>({
  id: "msg_a2", type: "assistant", model, content: [{ type: "text", text: "Second answer." }], time: { created: 1, completed: 2 }, ...extra,
});
const answerMessage: Message = { id: "msg_a2", role: "assistant", content: [{ type: "text", text: "Second answer." }] };
const question = (id: string, text: string): Message => ({ id, role: "user", content: [{ type: "text", text }] });
const ids = (messages: readonly Message[]) => messages.map((message) => message.id);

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

test("a fork prepared while the head's answer was still being written takes the request named then", async () => {
  // The module named the newest message it stored at prepare, the head's prompt; by the
  // fork's first question the answer to that request is finished, and is the base's.
  const { head, ask } = await servedHead();
  const fork = await ask({ at: "msg_u2", question: "msg_q1" }, [...headRows(), answerRow()], [question("msg_q1", "Q?")]);
  assert.deepEqual(ids(fork.messages), [...ids(head.messages), "msg_a2", "msg_q1"]);
});

test("a head that ran on, or whose request isn't kept, gives no base", async () => {
  const refused = async (step: Record<string, unknown>, stored: unknown[], served = servedHead()) => {
    const { ask, endpoint } = await served;
    await assert.rejects(ask({ question: "msg_q1", ...step }, stored, [question("msg_q1", "Q?")]), { code: "fork_base_unavailable" });
    return endpoint.calls.findLast((call) => call.path === "/oc2/step/refused")!.body;
  };
  // The head asked its model again after the fork was prepared.
  const ran = [...headRows(), answerRow(), fake<StoredRow>({ id: "msg_u3", type: "user", text: "Third turn." })];
  const report = await refused({ at: "msg_a2" }, ran);
  assert.equal(report.reason, "fork_base_unavailable");
  assert.match(String(report.detail), /the head ran on after its last request$/);
  // The fork was prepared on another request than the one the plugin keeps.
  assert.match(String((await refused({ at: "msg_a1" }, [...headRows(), answerRow()])).detail), /isn't the one the fork was prepared on$/);
  // A revert removed the newest message the kept request carried.
  assert.match(String((await refused({ at: "msg_a1" }, headRows().slice(0, 2))).detail), /no longer stores/);
  // A compaction marker written after the request: the head's next request starts anew.
  const marked = [...headRows(), answerRow(), fake<StoredRow>({ id: "msg_mk", type: "compaction", summary: "Before." })];
  assert.match(String((await refused({ at: "msg_a2" }, marked)).detail), /the head ran on/);
  // A plugin that never sent the head's request (a replaced server) keeps none.
  const fresh = (async () => {
    const answers: Record<string, unknown> = { "/oc2/step/refused": {} };
    const endpoint = module(answers);
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const ask = async (step: Record<string, unknown>, stored: unknown[], messages: readonly Message[]) => {
      answers["/oc2/surface"] = { managed: true, fork: { id: "fork_1", head: "ses_head", branch: [], ...step } };
      const fork = request("ses_forkx", messages);
      await thalamus.context(context({ ses_head: stored }), fork);
      return fork;
    };
    return { thalamus, endpoint, head: request("ses_head", []), ask };
  })();
  assert.match(String((await refused({ at: "msg_a2" }, [...headRows(), answerRow()], fresh)).detail), /isn't kept$/);
  // A fork that asked before and lost its base is not given another one.
  assert.match(String((await refused({ at: "msg_a2", branch: ["msg_q0"] }, [...headRows(), answerRow()])).detail), /no longer kept$/);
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
