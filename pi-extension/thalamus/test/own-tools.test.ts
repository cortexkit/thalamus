// CortexKit's tools and their questions in a person's own Pi (own/tools.ts). The call loop
// itself is tested with the OpenCode plugin, which has the same copy of it.
import assert from "node:assert/strict";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadPiSchema } from "../head/arguments.ts";
import type { ToolDefinition } from "../host.ts";
import { createOwnTools } from "../own/tools.ts";
import { unsent } from "../own/wire.ts";
import type { OwnAnswer, OwnCall, OwnQuestion, OwnTool, OwnToolReply } from "../own/wire.ts";
import { fake } from "./fakes.ts";

const PI_CLI = join(dirname(fileURLToPath(import.meta.url)), "..", "node_modules", "@earendil-works",
  "pi-coding-agent", "dist", "cli.js");

const TOOLS: OwnTool[] = [
  { name: "read", stands_in: "read", input_schema: { type: "object", properties: { path: { type: "string" } }, required: ["path"], additionalProperties: false } },
  { name: "bash", stands_in: "shell", description: "Runs a command." }, { name: "apply_patch", stands_in: "patch" }, { name: "aft_search" }, { name: "keep", only: "subagent" },
];
const until = async (condition: () => boolean) => {
  for (let i = 0; i < 400; i++) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
  throw new Error("nothing happened");
};

async function setup({ mode = "tui", hasUI = true, kept }: { mode?: string; hasUI?: boolean; kept?: OwnTool[] } = {}) {
  const registered = new Map<string, ToolDefinition>();
  const executed: unknown[] = [];
  const answers: OwnAnswer[] = [];
  const paths: string[] = [];
  const cancels: unknown[] = [];
  const settled: (string | undefined)[] = [];
  const dialogs: { title: string; signal: AbortSignal; decide(yes: boolean): void }[] = [];
  const state = { question: undefined as OwnQuestion | undefined, away: false, ends: () => {}, kept };
  const done = (text: string): OwnToolReply => ({ accepted: true, result: { outcome: "completed", result: { content: [{ type: "text", text }] } } });
  const call = (async (path: string, body: { answer?: OwnAnswer }) => {
    paths.push(path);
    if (state.away) throw unsent("away");
    if (path === "/own/tools") return { tools: TOOLS };
    if (path === "/own/tools/cancel") { cancels.push((body as { reason?: string }).reason); return {}; }
    if (path === "/own/tools/execute") {
      executed.push(body);
      return state.question === undefined ? done("ran") : { pending: true, question: state.question };
    }
    if (body.answer) {
      answers.push(body.answer);
      return done(body.answer.outcome === "allowed" ? "ran" : "Permission denied.");
    }
    await new Promise<void>((resolve) => { state.ends = resolve; });
    return done("ended without an answer");
  }) as OwnCall;
  const tools = createOwnTools({ call, loadSchema: () => loadPiSchema({ entry: PI_CLI }), settled: (_, waits) => settled.push(waits), kept: { read: async () => state.kept, write: async (next) => { state.kept = [...next]; } } });
  let active: string[] = [];
  await tools.start({
    registerTool: ((tool: ToolDefinition) => {
      registered.set(tool.name, tool);
      if (!active.includes(tool.name)) active.push(tool.name);
    }) as never,
    getActiveTools: () => active, setActiveTools: (names: string[]) => { active = names; },
  });
  const entry = { id: "e1", parentId: null, type: "message", message: { role: "assistant", content: [{ type: "toolCall", id: "call_1" }] } };
  const ctx = fake<Parameters<ToolDefinition["execute"]>[4]>({
    mode, hasUI, sessionManager: { getSessionId: () => "s1", getLeafId: () => "e1", getEntry: () => entry },
    ui: { confirm: (title: string, _message: string, { signal }: { signal: AbortSignal }) => new Promise<boolean>((resolve) => {
      signal.addEventListener("abort", () => resolve(false));
      dialogs.push({ title, signal, decide: resolve });
    }) },
  });
  const stop = new AbortController();
  const run = (name: string, params: unknown = {}) => registered.get(name)!.execute("call_1", params as never, stop.signal, undefined, ctx);
  return { registered, active: () => active, executed, answers, paths, cancels, settled, dialogs, state, stop, run };
}
const text = (result: Awaited<ReturnType<ToolDefinition["execute"]>>) => (result.content[0] as { text: string }).text;
const outside: OwnQuestion = { id: "q1", message: "Read a file outside the project: /x/a", permission: "external_directory", patterns: ["/x/a"], always: ["/x/a"], exception: true };

test("a tool with a role takes the place of Pi's own, and one that Pi has no counterpart for isn't offered", async () => {
  const { registered, run, executed, settled, state } = await setup();
  assert.deepEqual([...registered.keys()], ["read", "bash", "aft_search"]);
  assert.equal(registered.get("bash")!.description, "Runs a command.");
  assert.equal(text(await run("bash", { command: "ls" })), "ran");
  assert.deepEqual(executed, [{ session_id: "s1", call_id: "call_1", call_key: "s1/e1/call_1", tool: "bash", args: { command: "ls" } }]);
  assert.deepEqual(settled, [undefined]);
  assert.deepEqual(state.kept, TOOLS);
});

test("a folder whose tools changed since the last start has the new ones as soon as the module names them", async () => {
  const { active, state } = await setup({ kept: [...TOOLS.filter(({ name }) => name !== "bash"), { name: "ctx_search" }] });
  await until(() => active().includes("bash"));
  assert.deepEqual(active().toSorted(), ["aft_search", "bash", "read"]);
  assert.deepEqual(state.kept, TOOLS);
});

test("arguments that don't fit are refused instead of corrected", async () => {
  const { registered } = await setup();
  const prepare = registered.get("read")!.prepareArguments!;
  assert.deepEqual(prepare({ path: "a" }), { path: "a" });
  assert.throws(() => prepare({ path: 7 }));
});

test("only an exception is put to the person, with the provider's sentence", async () => {
  const ordinary = await setup();
  ordinary.state.question = { ...outside, permission: "edit", exception: false };
  assert.equal(text(await ordinary.run("read")), "ran");
  assert.deepEqual([ordinary.answers, ordinary.dialogs.length], [[{ question: "q1", outcome: "allowed" }], 0]);

  for (const [yes, outcome, said] of [[true, "allowed", "ran"], [false, "rejected", "Permission denied."]] as const) {
    const { state, dialogs, answers, run } = await setup();
    state.question = outside;
    const running = run("read");
    await until(() => dialogs.length === 1);
    assert.equal(dialogs[0]!.title, "Read a file outside the project: /x/a");
    dialogs[0]!.decide(yes);
    assert.equal(text(await running), said);
    assert.deepEqual(answers, [{ question: "q1", outcome }]);
  }
});

test("without a person at Pi's own screen the question counts as not shown", async () => {
  for (const where of [{ hasUI: false }, { mode: "rpc" }, { mode: "print" }]) {
    const { state, dialogs, answers, run } = await setup(where);
    state.question = outside;
    await run("read");
    assert.deepEqual([answers, dialogs.length], [[{ question: "q1", outcome: "unavailable" }], 0]);
  }
});

test("a dialog that nobody waits for any more closes, and its answer goes nowhere", async () => {
  const taken = await setup();
  taken.state.question = outside;
  const running = taken.run("read");
  await until(() => taken.dialogs.length === 1);
  taken.state.ends();
  assert.equal(text(await running), "ended without an answer");
  assert.ok(taken.dialogs[0]!.signal.aborted);
  assert.deepEqual(taken.answers, []);

  const { state, dialogs, answers, stop, paths, cancels, settled, run } = await setup();
  state.question = outside;
  const halted = run("read");
  await until(() => dialogs.length === 1);
  stop.abort();
  await assert.rejects(halted, { code: "cancelled" });
  assert.ok(dialogs[0]!.signal.aborted);
  assert.deepEqual([answers, paths.at(-1), cancels, settled], [[], "/own/tools/cancel", ["person_stopped"], ["tool_answer_unknown"]]);
});

test("the tools stay offered while CortexKit is away, and a call says that nothing was done", async () => {
  const { state, run } = await setup({ kept: TOOLS });
  state.away = true;
  await assert.rejects(run("bash"), /CortexKit isn't running, so nothing was done.*Pi's own tools/);
});
