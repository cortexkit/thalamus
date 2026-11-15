// Fork answers in the plugin (fork.ts and `renderFork` in index.ts): a fork's model
// request is the head's last served request, rebuilt and checked against the digest
// recorded when it was served, with the fork's own messages after it.
import assert from "node:assert/strict";
import { test } from "node:test";
import { branchMessages, servedDigest, servedRows } from "../fork.ts";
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

// Serve the head's request through the plugin, and answer what it reported it served.
// `handed` is the request's messages when they aren't simply `built` from `rows`.
async function serveHead(rows: StoredRow[] = headRows(), handed: readonly Message[] = built(rows)) {
  const endpoint = module({ "/oc2/surface": { ...surface, serve_id: 7 }, "/oc2/step/rendered": {} });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const head = request("ses_head", handed);
  await thalamus.context(context({ ses_head: rows }), head);
  await new Promise((resolve) => setTimeout(resolve, 0));
  const report = endpoint.calls.find((call) => call.path === "/oc2/step/rendered")!.body;
  return { head, served: report.served as Record<string, unknown> };
}

// The fork's step answer, as the module gives it for a question in the child session.
const forkStep = (served: Record<string, unknown>, branch: string[], question: string) => ({
  ...surface,
  fork: { head: "ses_head", digest: served.digest, parts: served.parts, newest: served.newest, marker: served.marker,
    surface, branch, question },
});

test("a head's served request is reported with its digest, the newest message it carried and its model", async () => {
  const { head, served } = await serveHead();
  assert.equal(served.serve_id, 7);
  assert.equal(served.digest, servedDigest(head));
  assert.equal(served.newest, "msg_u2");
  assert.equal(served.marker, null);
  assert.deepEqual(served.model, model);
  assert.deepEqual(Object.keys(served.parts as object), ["system", "messages", "tools", "model", "options"]);
});

test("a fork's request is the head's served request rebuilt, with the fork's own messages after it", async () => {
  const { head, served } = await serveHead();
  const question: Message = { id: "msg_q2", role: "user", content: [{ type: "text", text: "Second question?" }] };
  const earlier: Message[] = [
    { id: "msg_q1", role: "user", content: [{ type: "text", text: "First question?" }] },
    { id: "msg_f1", role: "assistant", content: [{ type: "text", text: "First fork answer." }] },
    // A failed question the branch leaves out.
    { id: "msg_qx", role: "user", content: [{ type: "text", text: "FAILED" }] },
  ];
  const endpoint = module({ "/oc2/surface": forkStep(served, ["msg_q1", "msg_f1"], "msg_q2"), "/oc2/step/rendered": {} });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const fork = request("ses_forkx", [...earlier, question]);
  // The head moved on after the fork's base was served: its newer rows aren't the base.
  const moved = [...headRows(), fake<StoredRow>({ id: "msg_a2", type: "assistant", model, content: [{ type: "text", text: "Later." }] })];
  await thalamus.context(context({ ses_head: moved }), fork);
  assert.equal(JSON.stringify(fork.system), JSON.stringify(head.system));
  assert.equal(JSON.stringify(fork.tools), JSON.stringify(head.tools));
  assert.equal(JSON.stringify(fork.options), JSON.stringify(head.options));
  assert.equal(JSON.stringify(fork.messages.slice(0, head.messages.length)), JSON.stringify(head.messages));
  assert.deepEqual(fork.messages.slice(head.messages.length).map((message) => message.id), ["msg_q1", "msg_f1", "msg_q2"]);
  // No tool a fork's model asks for ever runs.
  assert.throws(() => thalamus.gate(fake<ToolCallEvent>({ sessionID: "ses_forkx", tool: "board" })), { code: "tool_not_selected" });
  // A fork's request reports nothing a later fork could be based on.
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(endpoint.calls.find((call) => call.path === "/oc2/step/rendered")!.body.served, undefined);
});

test("a fork rebuilds a tool result with the members in the order OpenCode handed the head", async () => {
  // The head's messages written out as real OpenCode 2.2.3 hands them to the hook (the
  // member order of the recorded requests in test/step-records), not built by the
  // plugin's own restore: a head built by restore would agree with the rebuild whatever
  // order restore wrote.
  const rows = fake<StoredRow[]>([
    { id: "msg_u1", type: "user", text: "Run it." },
    { id: "msg_a1", type: "assistant", model, content: [
      { type: "tool", id: "call_1", name: "board", executed: false,
        state: { status: "completed", input: { path: "a" }, content: [{ type: "text", text: "done" }] } },
      { type: "tool", id: "call_2", name: "board", executed: false,
        state: { status: "error", input: { path: "b" }, error: "refused", content: [] } },
    ] },
    { id: "msg_a2", type: "assistant", model, content: [{ type: "text", text: "Ran it." }] },
  ]);
  const handed = fake<Message[]>([
    { id: "msg_u1", role: "user", content: [{ type: "text", text: "Run it." }], metadata: {} },
    { id: "msg_a1", role: "assistant", content: [
      { type: "tool-call", id: "call_1", name: "board", input: { path: "a" }, providerExecuted: false },
      { type: "tool-call", id: "call_2", name: "board", input: { path: "b" }, providerExecuted: false },
    ] },
    { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "board", result: { type: "text", value: "done" }, providerExecuted: false }] },
    { role: "tool", content: [{ type: "tool-result", id: "call_2", name: "board",
      result: { type: "error", value: { error: "refused", content: [] } }, providerExecuted: false }] },
    { id: "msg_a2", role: "assistant", content: [{ type: "text", text: "Ran it." }] },
  ]);
  const { head, served } = await serveHead(rows, handed);
  const question: Message = { id: "msg_q1", role: "user", content: [{ type: "text", text: "What ran?" }] };
  const endpoint = module({ "/oc2/surface": forkStep(served, [], "msg_q1"), "/oc2/step/rendered": {}, "/oc2/step/refused": {} });
  const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
  const fork = request("ses_forkx", [question]);
  await thalamus.context(context({ ses_head: rows }), fork);
  assert.equal(JSON.stringify(fork.messages.slice(0, head.messages.length)), JSON.stringify(head.messages));
  assert.deepEqual(fork.messages.slice(head.messages.length).map((message) => message.id), ["msg_q1"]);
  // A row kept below a compaction marker keeps the order heads have already sent it in.
  const below = restoreRow(rows[1]!, model)
    .flatMap((message): unknown[] => (Array.isArray(message.content) ? message.content : []))
    .find((part) => (part as { type?: unknown }).type === "tool-result");
  assert.deepEqual(Object.keys(below as object), ["type", "id", "name", "providerExecuted", "providerMetadata", "result"]);
});

test("a base whose rows changed or are gone is refused, never sent near-identical", async () => {
  const { served } = await serveHead();
  const ask = async (rows: unknown[]) => {
    const endpoint = module({ "/oc2/surface": forkStep(served, [], "msg_q1"), "/oc2/step/refused": {} });
    const thalamus = createThalamus({ call: endpoint.call, clean: async () => (text: string) => text });
    const fork = request("ses_forkx", [{ id: "msg_q1", role: "user", content: [{ type: "text", text: "Q?" }] }]);
    await assert.rejects(thalamus.context(context({ ses_head: rows }), fork), { code: "fork_base_unavailable" });
    return endpoint.calls.find((call) => call.path === "/oc2/step/refused")!.body;
  };
  // An answer OpenCode rewrote since it was served: the rebuilt messages differ.
  const rewritten = headRows();
  (rewritten[1] as unknown as { content: unknown[] }).content = [{ type: "text", text: "Another answer." }];
  const refused = await ask(rewritten);
  assert.equal(refused.reason, "fork_base_unavailable");
  assert.match(String(refused.detail), /differs from the head's in messages$/);
  // A revert removed the newest message the base carried.
  assert.equal((await ask(headRows().slice(0, 2))).reason, "fork_base_unavailable");
});

test("the rows a served request was built from end at its newest message and start at its marker", () => {
  const rows = fake<StoredRow[]>([{ id: "mk", type: "compaction", summary: "Before." }, { id: "u1", type: "user", text: "a" }, { id: "u2", type: "user", text: "b" }]);
  assert.deepEqual(servedRows(rows, { newest: "u1", marker: "mk" })!.map((row) => row.id), ["mk", "u1"]);
  assert.equal(servedRows(rows, { newest: "u1", marker: "other" }), null, "a newer marker");
  assert.equal(servedRows(rows, { newest: "gone", marker: "mk" }), null, "a reverted message");
  assert.equal(servedRows(rows.slice(1), { newest: "u1", marker: "mk" }), null, "no marker any more");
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
