// Background tasks in a person's own Pi (own/asking.ts, own/models.ts), asked through Pi's own
// model registry with the stand-in model that comes with Pi. How a task runs from the module's
// question to its answer (own/tasks.ts) is tested with the OpenCode plugin, which has the same
// copy of that file.
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxThinking } from "@earendil-works/pi-ai";
import { createAgentSession, DefaultResourceLoader, SessionManager, SettingsManager } from "@earendil-works/pi-coding-agent";
import { createAsking } from "../own/asking.ts";
import { effortsOf, listModels } from "../own/models.ts";
import type { Registry } from "../own/models.ts";
import type { Question } from "../own/tasks.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";
import { withoutProviderCredentials } from "./provider-env.ts";

const task = (more: Partial<Question> = {}): Question => ({
  task_id: "t1", conversation: "c1", chat: "chat", entry: { provider: "faux", model: "model", effort: "low", sign_in: { names: "provider", name: "faux" } },
  system: "You write summaries.", messages: [{ role: "user", text: "Sum this up." }], max_output_tokens: 4_000, ms: 60_000, ...more,
});
const signal = () => new AbortController().signal;

// The registry that Pi gives its extensions.
async function start() {
  const cwd = await mkdtemp(join(tmpdir(), "own-pi-tasks-"));
  const faux = fauxProvider({ provider: "faux", models: [{ id: "model", reasoning: true, contextWindow: 200_000, maxTokens: 8_000 }] });
  let registry: Registry | undefined;
  const settingsManager = SettingsManager.inMemory({ defaultProvider: "faux", defaultModel: "model" });
  const resourceLoader = new DefaultResourceLoader({
    cwd, agentDir: cwd, settingsManager, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true, disabledBuiltinExtensions: ["mcp"],
    extensionFactories: [(pi) => {
      (pi.registerProvider as (provider: typeof faux.provider) => void)(faux.provider);
      pi.on("session_start", (_event, ctx) => { registry = ctx.modelRegistry; });
    }],
  });
  await resourceLoader.reload();
  const manager = SessionManager.create(cwd, cwd);
  const { session } = await createAgentSession({ cwd, agentDir: cwd, settingsManager, resourceLoader, sessionManager: manager, model: faux.getModel() });
  await session.bindExtensions({ mode: "tui", uiContext: fake({}) });
  return { faux, manager, registry: registry!, settings: settingsManager };
}

test("a task's request holds only the task, and the chat isn't touched", async () => {
  const { faux, manager, registry } = await start();
  const asked: { messages: Observed[]; options: Observed }[] = [];
  const reply = (content: Parameters<typeof fauxAssistantMessage>[0], stopReason: "stop" | "length" = "stop") => (context: unknown, options: unknown) => {
    asked.push({ messages: (context as { messages: Observed[] }).messages, options: options as Observed });
    return fauxAssistantMessage(content, { stopReason });
  };
  faux.setResponses([reply([fauxThinking("Let me see."), fauxText("A summary.")]), reply("Nothing.", "length")]);
  const before = manager.getEntries().length;
  const asking = createAsking(registry);
  const first = await asking.ask(task(), signal());
  assert.deepEqual([first.state, first.state === "done" && [first.text, first.cut]], ["done", ["A summary.", false]]);
  const said = (messages: Observed[]) => messages.filter(({ role }) => role !== "system").map(({ content }) => (typeof content === "string" ? content : content.map((block: Observed) => block.text ?? block.thinking).join(" | ")));
  assert.deepEqual(said(asked[0]!.messages), ["Sum this up."]);
  assert.match(JSON.stringify(asked[0]!.messages), /You write summaries\./);
  assert.doesNotMatch(JSON.stringify(asked[0]!.messages), /toolsAdded":\[\{/);
  assert.deepEqual([asked[0]!.options.maxTokens, asked[0]!.options.reasoning, asked[0]!.options.sessionId], [4_000, "low", "cortexkit-c1"]);

  // The next round sends the model's reply back as it was, with its thinking.
  const messages: Question["messages"] = [{ role: "user", text: "Sum this up." }, { role: "assistant", text: "A summary." }, { role: "user", text: "What is new in it?" }];
  const second = await asking.ask(task({ task_id: "t2", messages }), signal());
  assert.deepEqual(said(asked[1]!.messages), ["Sum this up.", "Let me see. | A summary.", "What is new in it?"]);
  assert.equal(second.state === "done" && second.cut, true);
  assert.equal(manager.getEntries().length, before);
  // A conversation that is over, or one that another Pi began, goes on with the text alone.
  await asking.end("c1");
  faux.setResponses([reply("Still nothing.")]);
  await asking.ask(task({ task_id: "t3", messages }), signal());
  assert.deepEqual(said(asked[2]!.messages), ["Sum this up.", "A summary.", "What is new in it?"]);
});

test("Pi's refusals say whether a model can have worked on the task", async () => {
  const { registry } = await start();
  const failing = (status: number | undefined, errorMessage: string, headers = {}) => createAsking(fake<Registry>({
    getAvailableOfType: registry.getAvailableOfType!.bind(registry), isUsingOAuth: () => false, getProviderAuthStatus: () => ({ configured: true }),
    streamSimple: (_model: unknown, _context: unknown, { onResponse }: { onResponse: (response: object) => void }) => {
      if (status !== undefined) onResponse({ status, headers });
      return { result: async () => ({ stopReason: "error", errorMessage, content: [] }) };
    },
  })).ask(task(), signal());
  for (const [status, message, expected] of [
    [401, "invalid key", ["sign_in", "no"]], [429, "limit reached", ["limit", "no"]], [400, "prompt is too long: 300000 tokens", ["too_long", "no"]],
    [400, "unknown field", ["refused", "no"]], [529, "overloaded", ["overloaded", "no"]], [200, "stream ended", ["failed", "maybe"]], [undefined, "socket closed", ["failed", "maybe"]],
  ] as const) {
    const result = await failing(status, message);
    assert.deepEqual(result.state === "failed" && [result.code, result.started], expected, message);
  }
  const limited = await failing(429, "limit reached", { "Retry-After": "90" });
  assert.equal(limited.state === "failed" && limited.retry_after_ms, 90_000);
  const gone = await createAsking(registry).ask(task({ entry: { ...task().entry, model: "other" } }), signal());
  assert.equal(gone.state === "failed" && gone.code, "model_unavailable_now");
});

test("the list of models names Pi's sign-ins and default, and the efforts that Pi offers", async (t) => {
  withoutProviderCredentials(t);
  const { registry, settings } = await start();
  const list = await listModels(registry, settings.getGlobalSettings());
  const { sign_ins: [signIn], models: [model], default_model, complete } = list;
  assert.deepEqual([signIn!.provider, signIn!.names, signIn!.name], ["faux", "provider", "faux"]);
  assert.deepEqual([model!.provider, model!.model, model!.context, model!.output, model!.efforts], ["faux", "model", 200_000, 8_000, ["minimal", "low", "medium", "high"]]);
  assert.deepEqual([complete, default_model], [true, { provider: "faux", model: "model" }]);
  assert.deepEqual(effortsOf({ reasoning: false }), []);
  assert.deepEqual(effortsOf({ reasoning: true, thinkingLevelMap: { minimal: null, xhigh: "max" } }), ["low", "medium", "high", "xhigh"]);
});
