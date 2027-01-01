// Background tasks in a person's own OpenCode: the list of its models (own/models.ts), a task
// from the module's question to its answer (own/tasks.ts), and the request that OpenCode sends
// for it (own/asking.ts). OpenCode is played by the test.
import assert from "node:assert/strict";
import { test } from "node:test";
import { addressOf } from "../own/address.ts";
import { createAsking } from "../own/asking.ts";
import type { AskingHost } from "../own/asking.ts";
import { listModels } from "../own/models.ts";
import { createTasks } from "../own/tasks.ts";
import type { Question, TaskResult } from "../own/tasks.ts";
import { fake } from "./fakes.ts";

const model = (providerID: string, id: string, more: object = {}) => ({
  providerID, id, enabled: true, limit: { context: 200_000, output: 64_000 }, variants: [{ id: "low" }, { id: "high" }], cost: [], ...more,
});
const TOKENS = { input: 10, output: 5, reasoning: 2, cache: { read: 100, write: 7 } };

type Sent = { session: string; prompt: string; system: string[]; messages: { role: string; text: string }[]; tools: string[]; maxTokens?: number };

class App {
  models: object[] = [model("anthropic", "opus"), model("local", "qwen", { settings: { baseURL: "http://127.0.0.1:1234/v1" } })];
  providers: object[] = [{ id: "anthropic" }, { id: "local" }];
  active: Record<string, object | undefined> = { anthropic: { type: "credential", id: "cre_1", method: "oauth", label: "me@example.com" } };
  sessions = new Map<string, Record<string, any>>();
  sent: Sent[] = [];
  listed: object[] = [];
  // Whether OpenCode offers a limit for the answer; it doesn't for ChatGPT's sign-in.
  limit: number | undefined = 32_000;
  reply: (signal: AbortSignal) => Promise<unknown> = async () => ({ text: "A summary.", tokens: TOKENS, cost: 0 });
  // An error before OpenCode builds the request.
  unbuilt: unknown;
  private hook: (event: any) => Promise<void> | void = () => {};

  app = { version: "2.7.0" };

  ctx = fake<AskingHost>({
    app: this.app,
    model: { list: async () => ({ data: this.models }), default: async () => ({ data: this.models[0] }) },
    provider: { list: async () => ({ data: this.providers }) },
    integration: { connection: { active: async (id: string) => this.active[id] } },
    session: {
      hook: async (name: string, callback: (event: any) => void) => { assert.equal(name, "generate"); this.hook = callback; return { dispose: async () => {} }; },
      create: async (input: object) => { const id = `ses_task_${this.sessions.size + 1}`; this.sessions.set(id, input); return { id, ...input }; },
      remove: async ({ sessionID }: { sessionID: string }) => { this.sessions.delete(sessionID); },
      list: async (input: object) => ({ data: (this.listed.push(input), [...this.sessions].map(([id, input]) => ({ id, ...input }))) }),
      generate: async ({ sessionID, prompt }: { sessionID: string; prompt: string }, { signal }: { signal: AbortSignal }) => {
        if (this.unbuilt !== undefined) throw this.unbuilt;
        const event = {
          sessionID, system: [{ type: "text", text: "You are OpenCode." }], messages: [{ role: "user", content: [{ type: "text", text: prompt }] }],
          tools: { shell: {}, read: {} } as Record<string, object>, options: { ...(this.limit === undefined ? {} : { maxTokens: this.limit }) } as { maxTokens?: number },
        };
        await this.hook(event);
        this.sent.push({
          session: sessionID, prompt, system: event.system.map(({ text }) => text), tools: Object.keys(event.tools),
          messages: event.messages.map(({ role, content }) => ({ role, text: content.map(({ text }) => text).join("") })),
          ...(event.options.maxTokens === undefined ? {} : { maxTokens: event.options.maxTokens }),
        });
        return this.reply(signal);
      },
    },
  });
}

const task = (more: Partial<Question> = {}): Question => ({
  task_id: "t1", conversation: "c1", chat: "ses_1", entry: { provider: "anthropic", model: "opus", effort: "low", sign_in: { names: "credential", name: "cre_1" } },
  system: "You write summaries.", messages: [{ role: "user", text: "Sum this up." }], max_output_tokens: 8_000, ms: 60_000, ...more,
});

async function setup(app = new App()) {
  const errors: unknown[] = [];
  const asking = await createAsking(app.ctx, "/work/project", (error) => errors.push(error));
  return { app, asking, errors, tasks: createTasks(asking, { onError: (error) => errors.push(error) }) };
}
const code = (result: TaskResult) => result.state === "failed" ? [result.code, result.started] : [result.state];

test("a task's request holds only the task, on a session that nobody else uses", async () => {
  const { app, asking, tasks } = await setup();
  assert.deepEqual(await tasks.run(task()), { state: "done", text: "A summary.", cut: false, usage: { input: 10, output: 7, cache_read: 100, cache_write: 7 } });
  assert.deepEqual(app.sent, [{ session: "ses_task_1", prompt: "Sum this up.", system: ["You write summaries."], tools: [],
    messages: [{ role: "user", text: "Sum this up." }], maxTokens: 8_000 }]);
  const { parentID, model: chosen, location } = app.sessions.get("ses_task_1")!;
  assert.deepEqual([parentID, chosen, location], ["ses_1", { providerID: "anthropic", id: "opus", variant: "low" }, undefined]);
  assert.equal(asking.knows("ses_task_1"), true);

  // The second question of the conversation goes to the same session, with the reply between.
  const messages: Question["messages"] = [{ role: "user", text: "Sum this up." }, { role: "assistant", text: "A summary." }, { role: "user", text: "What is new in it?" }];
  await tasks.run(task({ task_id: "t2", messages }));
  assert.deepEqual([app.sent[1]!.session, app.sent[1]!.messages], ["ses_task_1", messages]);
  await tasks.end("c1");
  assert.equal(app.sessions.size, 0);
  assert.equal(asking.knows("ses_task_1"), true, "its deletion is no news for the module");
});

test("a task without a chat gets a session in the project's folder", async () => {
  const { app, tasks } = await setup();
  const { chat: _, ...nightly } = task();
  await tasks.run(nightly);
  assert.deepEqual([app.sessions.get("ses_task_1")!.location, app.sessions.get("ses_task_1")!.parentID], [{ directory: "/work/project" }, undefined]);
  await tasks.stop();
  assert.equal(app.sessions.size, 0);
});

test("a task without a chat goes under the folder's newest chat, so that no list of chats shows it", async () => {
  const { app, tasks } = await setup();
  const { chat: _, ...nightly } = task();
  app.sessions.set("ses_left", { metadata: { cortexkit_task: Date.now() } }).set("ses_newest", {}).set("ses_older", {});
  await tasks.run(nightly);
  const { parentID, location } = app.sessions.get("ses_task_4")!;
  assert.deepEqual([parentID, location], ["ses_newest", undefined]);
  assert.deepEqual(app.listed.at(-1), { directory: "/work/project", parentID: null, archived: false, order: "desc", limit: 5 });
});

test("asked again for the same task, the app answers and doesn't ask the model twice", async () => {
  const { app, tasks } = await setup();
  const [first, again] = await Promise.all([tasks.run(task()), tasks.run(task())]);
  assert.deepEqual(first, again);
  assert.deepEqual(await tasks.run({ task_id: "t1", conversation: "c1", only_result: true }), first);
  assert.deepEqual(await tasks.run(task()), first);
  assert.equal(app.sent.length, 1);
  await tasks.end("c1");
});

test("an unknown result-only task never asks the model", async () => {
  const { app, tasks } = await setup();
  const answer = await tasks.run({ task_id: "absent", conversation: "c1", only_result: true });
  assert.deepEqual(code(answer), ["interrupted", "maybe"]);
  assert.equal(app.sent.length, 0);
});

test("an answer that reached the limit counts as cut", async () => {
  const { app, tasks } = await setup();
  app.limit = 6;
  assert.equal((await tasks.run(task()) as { cut: boolean }).cut, true);
  // Where the sign-in takes no limit, none is sent.
  app.limit = undefined;
  assert.equal((await tasks.run(task({ task_id: "t2" })) as { cut: boolean }).cut, false);
  assert.deepEqual(app.sent.map(({ maxTokens }) => maxTokens), [6, undefined]);
  await tasks.stop();
});

test("OpenCode 2.6 offers no limit, so the plugin sets it wherever a sign-in can take one", async () => {
  const app = new App();
  app.app.version = "2.6.7";
  app.models.push(model("openai", "gpt"));
  app.active.openai = app.active.anthropic;
  app.limit = undefined;
  const { tasks } = await setup(app);
  await tasks.run(task());
  // ChatGPT refuses a request with a limit.
  const { sign_in } = task().entry;
  await tasks.run(task({ task_id: "t2", conversation: "c2", entry: { provider: "openai", model: "gpt", sign_in } }));
  assert.deepEqual(app.sent.map(({ maxTokens }) => maxTokens), [8_000, undefined]);
  await tasks.stop();
});

test("a failure says whether a model can have worked on the task", async () => {
  for (const [reason, expected] of [
    [{ _tag: "RateLimit", retryAfterMs: 90_000 }, ["limit", "no"]], [{ _tag: "Authentication" }, ["sign_in", "no"]],
    [{ _tag: "ContextOverflow" }, ["too_long", "no"]], [{ _tag: "ContentFilter" }, ["content_refused", "maybe"]],
    [{ _tag: "InvalidRequest" }, ["refused", "no"]], [{ _tag: "Network", delivery: "not-sent" }, ["offline", "no"]],
    [{ _tag: "Network", delivery: "accepted" }, ["offline", "maybe"]], [{ _tag: "Provider", http: { status: 529 } }, ["overloaded", "no"]],
    [{ _tag: "Provider", http: { status: 500 } }, ["failed", "maybe"]], [undefined, ["failed", "maybe"]],
  ] as const) {
    const { app, tasks } = await setup();
    app.reply = async () => { throw Object.assign(new Error("it failed"), { reason }); };
    const result = await tasks.run(task());
    assert.deepEqual(code(result), expected, JSON.stringify(reason));
    assert.equal((result as { retry_after_ms?: number }).retry_after_ms, reason?._tag === "RateLimit" ? 90_000 : undefined);
    await tasks.stop();
  }
  const { app, tasks } = await setup();
  app.unbuilt = new Error("Model not found");
  assert.deepEqual(code(await tasks.run(task())), ["model_unavailable_now", "no"]);
  await tasks.stop();
});

test("with another sign-in or without the model nothing is sent", async () => {
  const { app, tasks } = await setup();
  app.active.anthropic = { type: "credential", id: "cre_2", method: "oauth" };
  assert.deepEqual(code(await tasks.run(task())), ["model_unavailable_now", "no"]);
  app.models = [];
  assert.deepEqual(code(await tasks.run(task({ task_id: "t2" }))), ["model_unavailable_now", "no"]);
  assert.deepEqual([app.sent.length, app.sessions.size], [0, 0]);
});

test("a task ends when its time is over or the module takes it back", async () => {
  const { app, tasks } = await setup();
  app.reply = (signal) => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
  assert.deepEqual(code(await tasks.run(task({ ms: 20 }))), ["timed_out", "maybe"]);
  const running = tasks.run(task({ task_id: "t2", conversation: "c2" }));
  while (app.sent.length < 2) await new Promise((resolve) => setTimeout(resolve, 1));
  await tasks.end("c2");
  assert.deepEqual(code(await running), ["ended", "maybe"]);
  await tasks.stop();
});

test("an app that closes doesn't wait for a request that never ends", async () => {
  const { app, tasks } = await setup();
  app.reply = () => new Promise(() => {});
  const stuck = tasks.run(task());
  while (app.sent.length < 1) await new Promise((resolve) => setTimeout(resolve, 1));
  const started = performance.now();
  await tasks.stop();
  assert.ok(performance.now() - started < 3_000);
  assert.deepEqual(code(await stuck), ["ended", "maybe"]);
  assert.equal(app.sessions.size, 0);
});

test("a task that ends while OpenCode still prepares it sends nothing and leaves no session", async () => {
  const { app, tasks } = await setup();
  let go = () => {};
  const { create } = app.ctx.session;
  app.ctx.session.create = (async (input: never) => { await new Promise<void>((resolve) => { go = resolve; }); return create(input); }) as typeof create;
  const slow = tasks.run(task({ ms: 20 }));
  assert.deepEqual(code(await slow), ["timed_out", "maybe"]);
  go();
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.deepEqual([app.sent.length, app.sessions.size], [0, 0]);
  await tasks.stop();
});

test("the sessions of an app that died are removed, and no others", async () => {
  const app = new App();
  app.sessions.set("old", { title: "CortexKit background work", metadata: { cortexkit_task: 1 } });
  app.sessions.set("running", { title: "CortexKit background work", metadata: { cortexkit_task: Date.now() } });
  app.sessions.set("theirs", { title: "CortexKit background work" });
  await setup(app);
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual([...app.sessions.keys()], ["running", "theirs"]);
});

test("the list of models names the sign-in in use, and no secret", async () => {
  const app = new App();
  app.models.push(
    model("openrouter", "deep", { variants: [], limit: { context: 160_000, output: 64_000, input: 100_000 }, cost: [{ input: 0.28, output: 0.42, cache: { read: 0.028, write: 0 } }] }),
    model("google", "gemini", { variants: [] }), model("google", "off", { enabled: false }),
  );
  app.providers.push({ id: "openrouter", settings: { apiKey: "sk-secret" } }, { id: "google", integrationID: "google-key" });
  app.active["google-key"] = { type: "env", name: "GEMINI_API_KEY" };
  const list = await listModels(app.ctx);
  assert.deepEqual(list.sign_ins, [
    { provider: "anthropic", names: "credential", name: "cre_1", kind: "oauth", address: "internet" },
    { provider: "local", names: "provider", name: "local", kind: "none", address: "loopback" },
    { provider: "openrouter", names: "provider", name: "openrouter", kind: "key", address: "internet" },
    { provider: "google", names: "environment", name: "GEMINI_API_KEY", kind: "key", address: "internet" },
  ]);
  assert.deepEqual(list.models[2], { provider: "openrouter", model: "deep", context: 160_000, output: 64_000, input: 100_000, efforts: [],
    price_per_million: { input: 0.28, output: 0.42, cache_read: 0.028 } });
  assert.deepEqual([list.complete, list.default_model, list.models.length], [true, { provider: "anthropic", model: "opus" }, 4]);
  assert.doesNotMatch(JSON.stringify(list), /secret|example\.com/);
  app.models = [];
  assert.deepEqual((await listModels(app.ctx)).complete, false);
});

test("an address leads to this computer, to the network around it, or to the internet", () => {
  for (const [url, expected] of [
    ["http://localhost:11434/v1", "loopback"], ["http://[::1]:8080", "loopback"], ["http://127.0.0.2", "loopback"], ["http://192.168.1.5:8000", "private"],
    ["http://172.20.0.3", "private"], ["http://172.40.0.3", "internet"], ["http://studio.local", "private"], ["http://gpu-box:8000", "private"],
    ["http://[fd00::1]", "private"], ["https://api.example.com/v1", "internet"], ["https://127.0.0.1.example.com", "internet"], [undefined, "internet"],
  ] as const) assert.equal(addressOf(url), expected, String(url));
});
