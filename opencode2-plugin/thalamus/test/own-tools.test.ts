// CortexKit's tools and their permission questions in a person's own OpenCode (own/tools.ts,
// own/questions.ts). A small stand-in for OpenCode keeps rules and open questions as its
// permission service does, and one for the module runs calls that can ask.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { ToolContext, ToolEditor } from "../host.ts";
import { createQuestions } from "../own/questions.ts";
import { matches, restrictsShell, rulesForReading } from "../own/rules.ts";
import type { Rule } from "../own/rules.ts";
import { runCall } from "../own/running.ts";
import { createOwnTools } from "../own/tools.ts";
import { unsent } from "../own/wire.ts";
import type { OwnAnswer, OwnCall, OwnQuestion, OwnTool, OwnToolReply } from "../own/wire.ts";
import { fake } from "./fakes.ts";

const CHAT = "ses_own1";
type Tool = Parameters<ToolEditor["add"]>[0];
type Prompt = { id: string; sessionID: string; action: string; resources: string[]; save?: string[]; metadata?: Record<string, unknown>; source?: { type: "tool"; messageID: string; id: string }; settle(error?: unknown): void };

const tagged = (tag: string, message = "") => Object.assign(new Error(message), { _tag: tag });
const toolError = (inner: Error) => Object.assign(new Error(inner.message), { _tag: "Tool.Error", error: inner });

class App {
  rules: Rule[] = [];
  own: Rule[] = [];
  open: Prompt[] = [];
  asserted: Record<string, unknown>[] = [];
  replies: string[] = [];
  readable = true;
  app: { version: string };
  tools = new Map<string, Tool>([["read", "read"], ["edit", "edit"], ["write", "edit"], ["shell", "shell"]].map(([name, permission]) =>
    [name!, fake<Tool>({ name, description: "the app's", options: { permission }, execute: async () => ({ content: "the app's" }) })]));
  evaluate: (event: Parameters<ReturnType<typeof createQuestions>["evaluate"]>[0]) => void = () => {};
  private next = 1;
  constructor(version = "2.7.0") { this.app = { version }; }

  agent = { get: async () => ({ location: { directory: "/p" }, data: { id: "build", permissions: this.readable ? this.rules : "?" } }) };
  session = { get: async () => ({ id: CHAT, agent: "build", location: { directory: "/p" }, permissions: this.own }) };
  permission = {
    assert: async (input: Omit<Prompt, "id" | "settle">) => {
      this.asserted.push(input as unknown as Record<string, unknown>);
      const effects = input.resources.map((resource) => [...this.rules, ...this.own].findLast((rule) => matches(input.action, rule.action) && matches(resource, rule.resource))?.effect ?? "ask");
      const event = { ...input, effect: effects.includes("deny") ? "deny" : effects.includes("ask") ? "ask" : "allow" };
      if (event.effect === "deny") throw toolError(tagged("Permission.BlockedError", `Permission denied: ${input.action}`));
      this.evaluate(event);
      if (event.effect === "allow") return;
      await new Promise<void>((resolve, reject) => {
        const prompt: Prompt = { ...input, id: `per_${this.next++}`, settle: (error) => {
          this.open = this.open.filter((other) => other !== prompt);
          if (error === undefined) resolve(); else reject(error);
        } };
        this.open.push(prompt);
      });
    },
    list: async () => this.open,
    reply: async ({ requestID, decision }: { requestID: string; decision: string }) => {
      this.replies.push(decision);
      this.open.find(({ id }) => id === requestID)!.settle(decision === "reject" ? tagged("Permission.DeclinedError") : undefined);
    },
    hook: async () => ({ dispose: async () => {} }),
  };
  tool = { transform: async (change: (editor: ToolEditor) => void) => {
    const before = [...this.tools];
    change(fake<ToolEditor>({ get: (id: string) => this.tools.get(id), remove: (id: string) => this.tools.delete(id), add: (tool: Tool) => void this.tools.set(tool.name, tool) }));
    return { dispose: async () => { this.tools = new Map(before); } };
  } };
}

const question = (over: Partial<OwnQuestion> = {}): OwnQuestion => ({ id: "q1", permission: "edit", patterns: ["src/a.rs"], always: ["*"], metadata: { filepath: "src/a.rs" }, ...over });
const until = async (condition: () => boolean) => {
  for (let i = 0; i < 400; i++) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
  throw new Error("nothing happened");
};

// The module: `asks` are the questions the call puts one after the other before it runs.
class Module {
  tools: OwnTool[] = [
    { name: "read", stands_in: "read", input_schema: { type: "object", properties: { path: { type: "string" } } } },
    { name: "bash", stands_in: "shell", description: "Runs a command." },
    { name: "apply_patch", stands_in: "patch" }, { name: "search" }, { name: "fly", stands_in: "aeroplane" },
  ];
  asks: OwnQuestion[] = [];
  answers: OwnAnswer[] = [];
  paths: string[] = [];
  cancels: unknown[] = [];
  ran = 0;
  executed: unknown[] = [];
  fails: unknown[] = [];
  takesBack = false;
  lost = false;
  pure = false;
  missing: string[] | undefined;
  private waiting: OwnQuestion | undefined;
  private changed: (() => void)[] = [];
  private reply(): OwnToolReply {
    if (this.waiting !== undefined) return { pending: true, question: this.waiting };
    return { accepted: true, result: { outcome: "completed", result: { content: [{ type: "text", text: "ran" }] } } };
  }
  private advance() { this.waiting = this.asks.shift(); if (this.waiting === undefined) this.ran++; for (const go of this.changed.splice(0)) go(); }
  replace(question: OwnQuestion) { this.waiting = question; for (const go of this.changed.splice(0)) go(); }
  withdraw() { this.waiting = undefined; this.takesBack = true; for (const go of this.changed.splice(0)) go(); }
  call: OwnCall = (async (path: string, body: { answer?: OwnAnswer; knows?: string }) => {
    this.paths.push(path);
    const error = this.fails.shift();
    if (error !== undefined && error !== null) throw error;
    if (path === "/own/tools") return { tools: this.tools, ...(this.missing && { missing: this.missing }) };
    if (path === "/own/tools/cancel") { this.cancels.push((body as { reason?: string }).reason); return {}; }
    if (path === "/own/tools/execute") {
      this.executed.push(body);
      if (this.lost) return { accepted: true, ...(this.pure && { pure: true }), result: { outcome: "outcome_unknown", code: "result_lost", message: "this call may have run; check its effects before repeating it" } };
      this.advance();
      return this.reply();
    }
    if (body.answer) {
      this.answers.push(body.answer);
      this.waiting = undefined;
      if (body.answer.outcome !== "allowed") return { accepted: true, result: { outcome: "completed", result: "refused by the person" } };
      this.advance();
      return this.reply();
    }
    // A question that the app doesn't have yet is answered at once, everything else when it
    // changes, or never.
    if (this.waiting !== undefined && this.waiting.id !== body.knows) return this.reply();
    await new Promise<void>((resolve) => this.changed.push(resolve));
    return this.takesBack ? { accepted: true, result: { outcome: "completed", result: "ended without an answer" } } : this.reply();
  }) as OwnCall;
}

async function setup(version?: string) {
  const app = new App(version);
  const module = new Module();
  const questions = createQuestions(app as unknown as Parameters<typeof createQuestions>[0]);
  app.evaluate = questions.evaluate;
  const settled: (string | undefined)[] = [];
  let kept: OwnTool[] | undefined;
  const errors: unknown[] = [];
  // Each look at the clock moves it on by `step`.
  const clock = { at: 0, step: 0 };
  const plugin = () => createOwnTools({
    call: module.call, questions, now: () => (clock.at += clock.step), settled: (_, waits) => settled.push(waits), onError: (error) => errors.push(error),
    kept: { read: async () => kept, write: async (tools) => { kept = structuredClone(tools) as OwnTool[]; } },
  });
  const started = (await plugin().start(app as unknown as Parameters<ReturnType<typeof plugin>["start"]>[0]))!;
  const stop = new AbortController();
  const run = (name = "shell", id = "call_1") => app.tools.get(name)!.execute({ path: "a" }, fake<ToolContext>({ sessionID: CHAT, messageID: "msg_1", id, agent: "build", signal: stop.signal }));
  return { app, module, questions, settled, errors, plugin, started, run, stop, clock, kept: () => kept, keep: (tools: OwnTool[] | undefined) => { kept = tools; } };
}

test("a tool with a role takes the app's place, name and permission, and the others stand beside", async () => {
  const { app, run } = await setup();
  assert.deepEqual([...app.tools.keys()].sort(), ["edit", "opencode_read", "opencode_shell", "patch", "read", "search", "shell", "write"]);
  assert.equal(app.tools.get("shell")!.description, "Runs a command.");
  assert.equal(app.tools.get("shell")!.options!.permission, "shell");
  assert.equal(app.tools.get("edit")!.description, "the app's");
  assert.equal(app.tools.get("search")!.options!.permission, undefined);
  assert.deepEqual(await run(), { content: [{ type: "text", text: "ran" }] });
});

test("a folder whose tools changed since the last start has the new ones as soon as the module names them", async () => {
  const { app, module, plugin, kept, keep, started } = await setup();
  const start = async () => {
    const taken = await plugin().start(app as unknown as Parameters<ReturnType<typeof plugin>["start"]>[0]);
    for (let turn = 0; turn < 20; turn += 1) await new Promise((resolve) => setImmediate(resolve));
    return { after: [...app.tools.keys()], taken };
  };
  const all = module.tools;
  await started.dispose();
  // One was switched off since.
  module.tools = all.filter(({ name }) => name !== "search");
  const off = await start();
  assert.deepEqual([off.after.includes("search"), off.after.includes("shell")], [false, true]);
  assert.deepEqual(kept(), module.tools);
  await off.taken!.dispose();
  assert.equal(app.tools.get("shell")?.description, "the app's");
  // A part that isn't ready is no reason to take its tools away.
  keep(all);
  module.missing = ["magic-context"];
  assert.ok((await start()).after.includes("search"));
});

test("the texts of the tools name each tool as OpenCode knows it", async () => {
  const { app, module, plugin, keep } = await setup();
  module.tools = [
    { name: "bash", stands_in: "shell", description: "Runs a command." },
    { name: "bash_kill", description: "Ends a background bash task started with bash({ background: true }), or `bash`; see bash_status. Not for node/bash programs.", input_schema: {
      type: "object", required: ["bash"], properties: { bash: { type: "string", enum: ["bash"], description: "An id from bash, such as bash-6b45. Use apply_patch." } },
    } },
  ];
  keep(undefined);
  app.tools.clear();
  await plugin().start(app as unknown as Parameters<ReturnType<typeof plugin>["start"]>[0]);
  const { description, input } = app.tools.get("bash_kill")! as unknown as { description: string; input: unknown };
  assert.equal(description, "Ends a background shell task started with shell({ background: true }), or `shell`; see bash_status. Not for node/bash programs.");
  assert.deepEqual(input, {
    type: "object", required: ["bash"], properties: { bash: { type: "string", enum: ["bash"], description: "An id from shell, such as bash-6b45. Use patch." } },
  });
});

test("the tools come from the last start while CortexKit is away", async () => {
  const { app, module, plugin, keep } = await setup();
  const ctx = app as unknown as Parameters<ReturnType<typeof plugin>["start"]>[0];
  app.tools.clear();
  module.fails = [unsent("away")];
  await plugin().start(ctx);
  assert.equal(app.tools.size, 4);
  // Nothing kept and nobody there: the app keeps its own tools.
  keep(undefined);
  app.tools.clear();
  module.fails = [unsent("away")];
  await plugin().start(ctx);
  assert.equal(app.tools.size, 0);
});

test("a question goes to the app as it came, and the yes lets the call run", async () => {
  const { app, module, run, settled } = await setup();
  module.asks = [question()];
  const running = run("shell", "call_7");
  await until(() => app.open.length === 1);
  assert.equal(module.ran, 0);
  assert.deepEqual(app.asserted, [{
    sessionID: CHAT, agent: "build", action: "edit", resources: ["src/a.rs"], save: ["*"], metadata: { filepath: "src/a.rs", cortexkit_question: "q1" },
    source: { type: "tool", messageID: "msg_1", id: "call_7" },
  }]);
  app.open[0]!.settle();
  await running;
  assert.deepEqual(module.answers, [{ question: "q1", outcome: "allowed" }]);
  assert.equal(module.ran, 1);
  assert.deepEqual(settled, [undefined]);
  assert.deepEqual(module.executed, [{ session_id: CHAT, call_id: "call_7", call_key: "msg_1/call_7", tool: "bash", args: { path: "a" } }]);
});

test("two questions of one call come one after the other", async () => {
  const { app, module, run } = await setup();
  module.asks = [question({ id: "q1", permission: "external_directory", patterns: ["/x"] }), question({ id: "q2" })];
  const running = run();
  await until(() => app.open.length === 1);
  app.open[0]!.settle();
  await until(() => app.open.length === 1 && app.open[0]!.action === "edit");
  app.open[0]!.settle();
  await running;
  assert.deepEqual(module.answers.map(({ question: id }) => id), ["q1", "q2"]);
});

test("every no ends the call with the app's own error, after the provider heard it", async () => {
  const declined = tagged("Permission.DeclinedError");
  const words = toolError(tagged("Permission.CorrectedError", "use the other file"));
  for (const [error, answer] of [
    [declined, { question: "q1", outcome: "rejected" }],
    [words, { question: "q1", outcome: "rejected", message: "use the other file" }],
    [tagged("Permission.CancelledError"), { question: "q1", outcome: "cancelled" }],
    [new Error("no such session"), { question: "q1", outcome: "unavailable" }],
  ] as const) {
    const { app, module, run } = await setup();
    module.asks = [question()];
    const running = run();
    await until(() => app.open.length === 1);
    app.open[0]!.settle(error);
    await assert.rejects(running, (thrown) => thrown === error);
    assert.deepEqual(module.answers, [answer]);
    assert.equal(module.ran, 0);
  }
  const { app, module, run } = await setup();
  app.rules = [{ action: "edit", resource: "*", effect: "deny" }];
  module.asks = [question()];
  await assert.rejects(run(), /Permission denied: edit/);
  assert.deepEqual(module.answers, [{ question: "q1", outcome: "denied_by_rule" }]);
});

test("a question that nobody waits for any more leaves the screen without touching the others", async () => {
  const { app, module, run, stop, settled } = await setup();
  module.asks = [question()];
  const taken = run("shell", "call_1");
  await until(() => app.open.length === 1);
  const other = app.permission.assert({ sessionID: CHAT, action: "edit", resources: ["b"], source: { type: "tool", messageID: "msg_1", id: "call_2" } });
  module.withdraw();
  assert.deepEqual(await taken, { content: "ended without an answer" });
  await until(() => app.open.length === 1);
  assert.equal(app.open[0]!.source!.id, "call_2");
  app.open[0]!.settle();
  await other;
  assert.deepEqual(module.answers, []);

  module.takesBack = false;
  module.asks = [question({ id: "q9" })];
  const halted = run("shell", "call_3");
  await until(() => app.open.length === 1);
  stop.abort();
  await assert.rejects(halted, { code: "cancelled" });
  await until(() => app.open.length === 0);
  assert.equal(module.paths.at(-1), "/own/tools/cancel");
  assert.deepEqual(module.cancels, ["person_stopped"]);
  assert.deepEqual(module.answers, []);
  assert.equal(settled.at(-1), "tool_answer_unknown");
  assert.ok(!app.replies.includes("reject"));
});

test("taking a question back never answers the one that follows it", async () => {
  const { app, module, run } = await setup();
  // OpenCode lists its questions only after the next one has reached the screen.
  const { list } = app.permission;
  app.permission.list = async () => { await until(() => app.asserted.length === 2); return list(); };
  module.asks = [question()];
  const running = run();
  await until(() => app.open.length === 1);
  module.replace(question({ id: "q2", patterns: ["src/b.rs"] }));
  await until(() => app.replies.length === 1);
  await until(() => app.open.length === 1);
  assert.deepEqual(app.open[0]!.resources, ["src/b.rs"]);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(module.ran, 0);
  app.open[0]!.settle(tagged("Permission.DeclinedError"));
  await assert.rejects(running);
  assert.deepEqual(module.answers, [{ question: "q2", outcome: "rejected" }]);
  assert.equal(module.ran, 0);
});

test("a question taken back before OpenCode has it never reaches the screen", async () => {
  const { app, module, run } = await setup();
  let go = () => {};
  const { get } = app.agent;
  app.agent.get = async () => { await new Promise<void>((resolve) => { go = resolve; }); return get(); };
  module.asks = [question({ permission: "bash", patterns: ["bash_write yes"], about: "terminal_text" })];
  const running = run();
  await until(() => module.paths.at(-1) === "/own/tools/wait");
  module.withdraw();
  assert.deepEqual(await running, { content: "ended without an answer" });
  go();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(app.asserted.length, 0);
});

test("a call that ran out of time is cancelled, but not as stopped by the person", async () => {
  const cancelled: unknown[] = [];
  const key = { session_id: "s1", call_id: "call_1", call_key: "m1/call_1" };
  const call = (async (path: string, body: unknown) => {
    if (path === "/own/tools/cancel") { cancelled.push(body); return {}; }
    return { pending: true };
  }) as OwnCall;
  const never = () => { throw new Error("nobody is asked"); };
  const ended = await runCall({ call, key, tool: "bash", args: {}, limitMs: 0, signal: new AbortController().signal, ask: never, withdraw: never, now: Date.now, onError: never });
  assert.deepEqual([ended, cancelled], [{ reply: "unknown" }, [key]]);
});

test("a call without effects that a restart cut off runs once more, unless it asked the person", async () => {
  const cut: OwnToolReply = { accepted: true, result: { outcome: "outcome_unknown", code: "provider_route_closed" } };
  const late: OwnToolReply = { accepted: true, result: { outcome: "outcome_unknown", code: "deadline_exceeded" } };
  const done: OwnToolReply = { accepted: true, result: { outcome: "completed", result: "seen" } };
  const run = async (pure: boolean, replies: (OwnToolReply | "asks")[]) => {
    const keys: string[] = [];
    const call = (async (path: string, body: { call_key: string; answer?: OwnAnswer }) => {
      if (path === "/own/tools/execute") keys.push(body.call_key);
      if (path === "/own/tools/wait" && body.answer === undefined) return new Promise(() => {});
      const reply = replies.shift();
      if (reply === "asks") return { pending: true, question: question() };
      return pure && reply?.result?.outcome === "outcome_unknown" ? { ...reply, pure } : reply;
    }) as OwnCall;
    const { reply } = await runCall({
      call, key: { session_id: "s1", call_id: "call_1", call_key: "m1/call_1" }, tool: "bash_watch", args: {}, limitMs: 60_000, signal: undefined,
      ask: async () => ({ answer: { outcome: "allowed" } }), withdraw: () => {}, now: Date.now, onError: (error) => { throw error; },
    });
    return [reply, keys];
  };
  assert.deepEqual(await run(true, [cut, done]), [done, ["m1/call_1", "m1/call_1/again"]]);
  assert.deepEqual(await run(true, [cut, cut, done]), [{ ...cut, pure: true }, ["m1/call_1", "m1/call_1/again"]], "only once");
  assert.deepEqual(await run(false, [cut, done]), [cut, ["m1/call_1"]]);
  assert.deepEqual(await run(true, [late, done]), [{ ...late, pure: true }, ["m1/call_1"]]);
  assert.deepEqual(await run(true, ["asks", cut, done]), [{ ...cut, pure: true }, ["m1/call_1"]]);
  // A call that reaches a module about to stop isn't sent on, so any tool's is sent again.
  const early: OwnToolReply = { accepted: true, result: { outcome: "provider_error", code: "call_not_run", message: "", detail: { reason: "restart" } } };
  const other: OwnToolReply = { accepted: true, result: { outcome: "provider_error", code: "call_not_run", message: "", detail: null } };
  assert.deepEqual(await run(true, [cut, early, done]), [done, ["m1/call_1", "m1/call_1/again", "m1/call_1/again2"]]);
  assert.deepEqual(await run(false, [early, done]), [done, ["m1/call_1", "m1/call_1/again"]]);
  assert.deepEqual(await run(false, [early, cut, done]), [cut, ["m1/call_1", "m1/call_1/again"]]);
  assert.deepEqual(await run(true, [other, done]), [other, ["m1/call_1"]]);
  assert.deepEqual(await run(false, ["asks", early, done]), [early, ["m1/call_1"]]);
});

test("a lost call says that it changed nothing when the tool that ran has no effects", async () => {
  const { module, run } = await setup();
  module.lost = true;
  await assert.rejects(run("read"), /check its effects/);
  module.pure = true;
  await assert.rejects(run("read"), /It changed nothing, so you can call it again/);
});

test("a call survives a restart of the module, and says so when CortexKit isn't there at all", async () => {
  const { app, module, run, clock } = await setup();
  module.asks = [question()];
  module.fails = [new Error("connection lost"), null, unsent("away"), unsent("away")];
  const running = run();
  await until(() => app.open.length === 1);
  app.open[0]!.settle();
  assert.deepEqual(await running, { content: [{ type: "text", text: "ran" }] });
  // A restart takes about 15 seconds.
  clock.step = 5_000;
  module.fails = Array.from({ length: 3 }, () => unsent("away"));
  assert.deepEqual(await run(), { content: [{ type: "text", text: "ran" }] });
  module.fails = Array.from({ length: 50 }, () => unsent("away"));
  await assert.rejects(run(), /CortexKit isn't running, so nothing was done.*OpenCode's own tools/);
});

test("a place outside the project asks only when a rule of the person's says so", async () => {
  const outside = question({ permission: "external_directory", patterns: ["/x/a"], rules_only: true });
  for (const [rules, own, outcome, asked] of [
    [[], [], "allowed", 0],
    [[{ action: "*", resource: "*", effect: "deny" }], [{ action: "external_directory", resource: "/x/*", effect: "allow" }], "allowed", 0],
    [[{ action: "external_directory", resource: "/x/*", effect: "deny" }], [], "denied_by_rule", 0],
    [[{ action: "external_directory", resource: "*", effect: "ask" }], [], "allowed", 1],
  ] as [Rule[], Rule[], string, number][]) {
    const { app, module, run } = await setup();
    app.rules = rules;
    app.own = own;
    module.asks = [{ ...outside }];
    const running = run();
    if (asked) {
      await until(() => app.open.length === 1);
      app.open[0]!.settle();
    }
    await running;
    assert.equal(app.asserted.length, asked, JSON.stringify(rules));
    assert.equal(module.answers[0]!.outcome, outcome);
  }
});

const ALLOW: Rule = { action: "*", resource: "*", effect: "allow" };
const NO_PUSH: Rule = { action: "shell", resource: "git push *", effect: "deny" };

test("an unreadable command is asked about as soon as any rule restricts commands", async () => {
  const unreadable = question({ permission: "bash", patterns: ["*"], always: [], metadata: {}, about: "unreadable_command" });
  for (const [version, rules, asked] of [["2.7.0", [ALLOW], false], ["2.7.0", [ALLOW, NO_PUSH], true], ["2.4.3", [ALLOW], true], ["2.7.0-next.1", [ALLOW], true]] as [string, Rule[], boolean][]) {
    const { app, module, run } = await setup(version);
    app.rules = rules;
    module.asks = [{ ...unreadable }];
    const running = run();
    if (asked) {
      await until(() => app.open.length === 1);
      assert.equal(app.open[0]!.action, "shell");
      app.open[0]!.settle();
    }
    await running;
    // OpenCode's own check of a command that nobody can read looks for a reason.
    assert.deepEqual(app.asserted[0]!.metadata, { ...(asked ? {} : { reason: "" }), cortexkit_question: "q1" }, version);
  }
  // Another call isn't asked about because this one was.
  const { app } = await setup();
  app.rules = [ALLOW, NO_PUSH];
  await app.permission.assert({ sessionID: CHAT, action: "shell", resources: ["*"], source: { type: "tool", messageID: "msg_1", id: "call_1" } });
  assert.equal(app.open.length, 0);
});

test("text for a terminal is asked about unless a rule of its own allows it", async () => {
  const text = question({ permission: "bash", patterns: ["bash_write yes"], always: [], metadata: {}, about: "terminal_text" });
  const own: Rule = { action: "shell", resource: "bash_write *", effect: "allow" };
  for (const [rules, asked] of [[[ALLOW], false], [[ALLOW, NO_PUSH], true], [[ALLOW, NO_PUSH, own], false]] as [Rule[], boolean][]) {
    const { app, module, run } = await setup();
    app.rules = rules;
    module.asks = [{ ...text }];
    const running = run();
    if (asked) {
      await until(() => app.open.length === 1);
      app.open[0]!.settle();
    }
    await running;
    assert.equal(app.replies.length, 0);
  }
  // Rules that can't be read count as rules that restrict something.
  const { app, module, run } = await setup();
  app.rules = [ALLOW];
  app.readable = false;
  module.asks = [{ ...text }];
  app.permission.assert = async (input) => { app.asserted.push(input as unknown as Record<string, unknown>); };
  await run();
  assert.equal(app.asserted.length, 1);
});

test("patterns match as OpenCode matches them", () => {
  assert.ok(matches("git push", "git push *") && matches("git push origin", "git push *") && !matches("git pushed", "git push *"));
  assert.ok(matches("C:\\a\\b", "C:/a/*") && matches("a.b", "a.b") && !matches("axb", "a.b") && matches("ab", "a?"));
  assert.ok(matches("GIT PUSH", "git push *", "win32") && !matches("GIT PUSH", "git push *", "linux"));
  assert.ok(!restrictsShell({ agent: [NO_PUSH, ALLOW], session: [] }));
  assert.ok(restrictsShell({ agent: [ALLOW], session: [{ action: "bash", resource: "rm *", effect: "ask" }] }));
  assert.ok(!restrictsShell({ agent: [{ action: "edit", resource: "*", effect: "deny" }, ALLOW], session: [] }));
});

test("a search is told which files the agent may read, and nothing else is", async () => {
  const { app, module, run } = await setup();
  const sent = async (name: string) => { await run(name, `call_${module.executed.length}`); return (module.executed.at(-1) as { read_rules?: unknown }).read_rules; };
  app.rules = [{ action: "*", resource: "*", effect: "allow" }];
  assert.equal(await sent("search"), undefined, "rules that close nothing");
  app.rules.push({ action: "read", resource: "*.env", effect: "ask" }, { action: "edit", resource: "*", effect: "deny" });
  app.own = [{ action: "read", resource: "keys/*", effect: "deny" }];
  assert.deepEqual(await sent("search"), { version: 1, rules: [{ resource: "*", effect: "allow" }, { resource: "*.env", effect: "ask" }, { resource: "keys/*", effect: "deny" }] });
  assert.equal(await sent("shell"), undefined, "a tool that asks for itself");
  app.readable = false;
  assert.deepEqual(await sent("search"), { version: 1, unknown: true });
});

test("a general ask is answered by the question about the search", () => {
  const read = (...rules: [string, Rule["effect"]][]) => rulesForReading({ agent: rules.map(([resource, effect]) => ({ action: "*", resource, effect })), session: [] });
  assert.equal(read(["*", "ask"]), undefined);
  assert.deepEqual(read(["*", "ask"], ["*.env", "ask"]), { version: 1, rules: [{ resource: "*", effect: "allow" }, { resource: "*.env", effect: "ask" }] });
  // OpenCode's own rule about `.env` files comes before a person's "ask about everything".
  assert.deepEqual(read(["*", "allow"], ["*.env", "deny"], ["*.md", "allow"], ["*", "ask"]), { version: 1, rules: [{ resource: "*", effect: "allow" }, { resource: "*.env", effect: "ask" }] });
  assert.equal(read(["*", "deny"], ["*", "ask"]), undefined);
  assert.deepEqual(read(["*", "deny"], ["src/*", "allow"]), { version: 1, rules: [{ resource: "*", effect: "deny" }, { resource: "src/*", effect: "allow" }] });
  assert.deepEqual(read(...Array.from({ length: 1_025 }, (_, i): [string, "deny"] => [`f${i}`, "deny"])), { version: 1, unknown: true });
});

// The cases that Agent Foundational Toolkit holds its own matching against.
test("read rules match the files that Agent Foundational Toolkit takes them for", () => {
  const cases: { pattern: string; path: string; platform: NodeJS.Platform; matches: boolean }[] = JSON.parse(readFileSync(new URL("./read-rule-wildcards.json", import.meta.url), "utf8"));
  for (const { pattern, path, platform, matches: expected } of cases) assert.equal(matches(path, pattern, platform), expected, `${pattern} on ${path} (${platform})`);
});
