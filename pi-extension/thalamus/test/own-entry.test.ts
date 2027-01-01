// The entry of the extension in a person's own Pi (own/index.ts), run by Pi's own session with
// the stand-in model that comes with Pi. The module is played by the test.
import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, realpath, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai";
import * as piPackage from "@earendil-works/pi-coding-agent";
import {
  createAgentSession, DefaultResourceLoader, sessionEntryToContextMessages, SessionManager, SettingsManager, VERSION as PI_VERSION,
} from "@earendil-works/pi-coding-agent";
import { loadPiSchema } from "../head/arguments.ts";
import type { ExtensionAPI } from "../host.ts";
import { pisTools, setupOwn } from "../own/index.ts";
import type { Asked, Route } from "../own/link.ts";
import { storeOf } from "../own/store.ts";
import { VERSION } from "../own/version.ts";
import type { OwnTool } from "../own/wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";
import { Module } from "./own-module.ts";
import { withoutProviderCredentials } from "./provider-env.ts";

const here = dirname(fileURLToPath(import.meta.url));
const PI_CLI = join(here, "..", "node_modules", "@earendil-works", "pi-coding-agent", "dist", "cli.js");
const TOOLS: OwnTool[] = [
  { name: "read", stands_in: "read", description: "CortexKit reads.", input_schema: { type: "object", properties: { path: { type: "string" } } } },
  { name: "grep", stands_in: "grep", description: "CortexKit greps." }, { name: "aft_search", description: "Finds code." },
];

type Options = {
  home?: string; manager?: (cwd: string, dir: string) => SessionManager; env?: NodeJS.ProcessEnv;
  others?: ((pi: ExtensionAPI) => void)[]; away?: boolean; missing?: string[]; tooOld?: string[];
};

// A person's Pi with one chat.
async function start({ home, manager: open = (cwd, dir) => SessionManager.create(cwd, dir), env = {}, others = [], away = false, missing, tooOld }: Options = {}) {
  home ??= await realpath(await mkdtemp(join(tmpdir(), "own-pi-entry-")));
  const [cwd, agentDir] = [join(home, "project"), join(home, "agent")];
  const sessions = join(agentDir, "sessions", "--project--");
  await mkdir(cwd, { recursive: true });
  const faux = fauxProvider({ provider: "faux", models: [{ id: "model", contextWindow: 200_000, maxTokens: 8_000 }] });
  const manager = open(cwd, sessions);
  const module = new Module({ entries: () => manager.getBranch() });
  module.away = away;
  const sent: { method: string; params: Observed }[] = [];
  const said: string[] = [];
  let ask: Asked = async () => ({});
  const answer = async (method: string, params: Observed): Promise<unknown> => {
    if (method === "personal.open") return module.open();
    if (method !== "personal.exchange") return {};
    const { path, body } = params;
    if (path === "/own/tools") return { tools: TOOLS, ...(missing ? { missing } : {}), ...(tooOld ? { too_old: tooOld } : {}) };
    if (path === "/own/tools/execute") return { accepted: true, result: { outcome: "completed", result: { content: [{ type: "text", text: `${body.tool} ran` }] } } };
    return module.call(path, body, 0);
  };
  const settingsManager = SettingsManager.inMemory({ compaction: { enabled: true, reserveTokens: 20_000 } });
  const resourceLoader = new DefaultResourceLoader({
    cwd, agentDir, settingsManager, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true, disabledBuiltinExtensions: ["mcp"],
    extensionFactories: [...others, (pi) => {
      (pi.registerProvider as (provider: typeof faux.provider) => void)(faux.provider);
      setupOwn(pi, {
        env: { XDG_DATA_HOME: join(home, "data"), ...env }, loadSchema: () => loadPiSchema({ entry: PI_CLI }), waits: { first: 200, step: 200, silent: 50, marker: 200 },
        pi: async () => ({ version: PI_VERSION, agentDir, toMessages: sessionEntryToContextMessages, tools: (folder, settings) => pisTools(piPackage as Parameters<typeof pisTools>[0], folder, settings) }),
        dial: () => async (asked): Promise<Route> => {
          if (module.away) throw Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" });
          ask = asked;
          return { get live() { return !module.away; }, close() {}, async request(method, params) { sent.push({ method, params }); return answer(method, params); } };
        },
      });
    }],
  });
  await resourceLoader.reload();
  const { session } = await createAgentSession({ cwd, agentDir, settingsManager, resourceLoader, sessionManager: manager, model: faux.getModel() });
  const errors: string[] = [];
  await session.bindExtensions({ mode: "tui", uiContext: fake({ notify: (message: string) => said.push(message) }), onError: ({ error }) => errors.push(error) });
  // What the model was sent, one record for each request.
  const requests: { system: string; tools: Map<string, string>; texts: string[] }[] = [];
  const replies = (...contents: (string | Parameters<typeof fauxAssistantMessage>[0])[]) => faux.setResponses(contents.map((content) => (context) => {
    const { messages } = context as unknown as { messages: Observed[] };
    const system = messages.filter(({ role }) => role === "system");
    requests.push({
      system: system.map(({ content }) => (typeof content === "string" ? content : JSON.stringify(content))).join("\n"),
      tools: new Map(system.flatMap(({ toolsAdded = [] }) => toolsAdded.map((tool: Observed) => [tool.name, tool.description]))),
      texts: messages.filter(({ role }) => role !== "system").map(({ content }) => (typeof content === "string" ? content : content.map((block: Observed) => block.text ?? block.type).join(" | "))),
    });
    return fauxAssistantMessage(content as string);
  }));
  const paths = () => sent.map(({ method, params }) => params?.path ?? method);
  return { home, cwd, agentDir, sessions, session, manager, module, sent, said, errors, requests, replies, paths, ask: (method: string, params: unknown) => ask(method, params, new AbortController().signal) };
}
const settle = () => new Promise((resolve) => setTimeout(resolve, 20));

test("a notice is stored once in Pi's journal and the model reads the exact text", async () => {
  const pi = await start();
  pi.module.history = "app";
  pi.replies("ready");
  await pi.session.prompt("Start here");
  const notice = { session_id: pi.manager.getSessionId(), message_id: "msg_notice", text: "Command finished.\n", source: "aft", start: false };
  assert.deepEqual(await pi.ask("notice", notice), { state: "handed" });
  assert.deepEqual(await pi.ask("notice", notice), { state: "handed" });
  await settle();
  assert.equal(pi.requests.length, 1, "a steer didn't start a turn");
  pi.replies("next reply");
  await pi.session.prompt("Continue");
  assert.ok(pi.requests.at(-1)?.texts.includes(notice.text));
  const file = await readFile(pi.manager.getSessionFile()!, "utf8");
  const messages = file.trim().split("\n").map((line) => JSON.parse(line)).filter((entry) => entry.customType === "cortexkit-notice");
  assert.equal(messages.length, 1);
  assert.equal(messages[0].content, notice.text);
  assert.deepEqual(messages[0].details, { cortexkit: { id: notice.message_id, source: "aft" } });
});

for (const start_ of [true, false]) test(`a notice during a turn is read at the turn's next step${start_ ? "" : ", also one that may start none"}`, async () => {
  const pi = await start();
  pi.module.history = "app";
  pi.replies([fauxToolCall("read", { path: "a" })], "done");
  const notice = { session_id: pi.manager.getSessionId(), message_id: "msg_notice", text: "Command finished.\n", source: "aft", start: start_ };
  const asked: Promise<unknown>[] = [];
  pi.session.subscribe((event) => { if (event.type === "tool_execution_start") asked.push(pi.ask("notice", notice)); });
  await pi.session.prompt("Look at a");
  await settle();
  assert.deepEqual(await Promise.all(asked), [{ state: "handed" }]);
  assert.equal(pi.requests.length, 2);
  assert.ok(pi.requests[1]!.texts.includes(notice.text));
});

test("a chat gets the tools and the guidance ahead of its first request, and the module hears which app this is", async () => {
  const before = Math.floor(process.uptime() * 1000);
  const pi = await start();
  pi.module.history = "app";
  pi.replies([fauxToolCall("read", { path: "a" })], "done");
  await pi.session.prompt("Look at a");
  await settle();
  assert.deepEqual(pi.errors, []);
  const uptime = pi.sent[0]!.params.app.uptime_ms;
  assert.ok(Number.isInteger(uptime) && uptime >= before && uptime <= Math.floor(process.uptime() * 1000));
  assert.deepEqual(pi.sent[0], { method: "personal.attach", params: {
    format: 1, app: { harness: "pi", version: PI_VERSION, pid: process.pid, uptime_ms: uptime }, plugin: VERSION, folder: pi.cwd,
    store: { sessions: join(pi.agentDir, "sessions"), config: pi.agentDir },
  } });
  assert.deepEqual(pi.sent.find(({ method }) => method === "personal.open")!.params, { session_id: pi.manager.getSessionId(), file: pi.manager.getSessionFile(), compacts: true, first: true });
  const [first, second] = pi.requests;
  assert.match(first!.system, /\n\nUse the tools\.$/);
  // Pi keeps its own grep switched off; ours takes its place switched on.
  assert.deepEqual(["read", "grep", "aft_search"].map((name) => first!.tools.get(name)), ["CortexKit reads.", "CortexKit greps.", "Finds code."]);
  assert.ok(first!.tools.has("bash"), "a tool that nobody stands in for stays Pi's");
  assert.equal(second!.texts.at(-1), "read ran");
  assert.equal(second!.system, first!.system);
});

test("without CortexKit Pi works by itself, and the person hears that its tools are missing", async () => {
  const pi = await start({ away: true });
  pi.replies("hello");
  await pi.session.prompt("Hi");
  assert.deepEqual([pi.errors, pi.sent, pi.requests[0]!.texts], [[], [], ["Hi"]]);
  assert.doesNotMatch(pi.requests[0]!.system, /Use the tools/);
  assert.notEqual(pi.requests[0]!.tools.get("read"), "CortexKit reads.");
  assert.equal(pi.said.length, 1);
  assert.match(pi.said[0]!, /missing until you restart Pi/);
});

test("while CortexKit isn't running, a chat works with Pi's own tools", async () => {
  const { home, session } = await start();
  await session.prompt("Hi").catch(() => {});
  session.dispose();
  const pi = await start({ home, away: true });
  pi.module.history = "app";
  await writeFile(join(pi.cwd, "note.txt"), "the gate code is 7391");
  const turn = async (text: string) => {
    const from = pi.requests.length;
    pi.replies([fauxToolCall("read", { path: "note.txt" })], [fauxToolCall("read", { path: "note.txt" })], "done");
    await pi.session.prompt(text);
    await settle();
    const [first, , last] = pi.requests.slice(from);
    const results = pi.manager.getBranch().flatMap((entry) => (entry.type === "message" && entry.message.role === "toolResult" ? [JSON.stringify(entry.message.content)] : [])).slice(-2);
    return { first: first!, last: last!, results };
  };
  const alone = await turn("The app was started without CortexKit");
  assert.ok(alone.results.every((result) => result.includes("7391")), String(alone.results));
  assert.notEqual(alone.first.tools.get("read"), "CortexKit reads.");
  assert.ok(!alone.first.tools.has("aft_search") && alone.first.tools.has("bash"));
  assert.ok(!alone.first.system.includes("Use the tools."));
  // The link tries again a second after an attempt that failed. On a busy computer the last one
  // can end a while after the turn.
  const again = () => new Promise((resolve) => setTimeout(resolve, 2_500));
  pi.module.away = false;
  await again();
  const back = await turn("CortexKit runs again");
  assert.ok(back.results.every((result) => result.includes("read ran")), String(back.results));
  assert.equal(back.last.tools.get("read"), "CortexKit reads.");
  pi.module.away = true;
  const left = await turn("It stops while the chat is open");
  assert.match(left.results[0]!, /CortexKit isn't running/);
  assert.match(left.results[1]!, /7391/);
  assert.deepEqual(pi.errors, []);
});

test("a set of tools that lacks a slow part is used but not kept for the next start", async () => {
  const first = await start({ missing: ["aft"] });
  assert.match(first.said[0]!, /missing until you restart Pi/);
  assert.ok(first.session.getActiveToolNames().includes("aft_search"));
  const second = await start({ home: first.home, away: true });
  assert.ok(!second.session.getActiveToolNames().includes("aft_search"));
  await start({ home: first.home });
  await settle();
  const third = await start({ home: first.home, away: true });
  assert.ok(third.session.getActiveToolNames().includes("aft_search"));
  assert.deepEqual(third.said, []);
});

test("the person hears which part of CortexKit is too old for Pi", async () => {
  const pi = await start({ tooOld: ["magic-context"] });
  assert.deepEqual(pi.said, ["Context and Memory Manager is too old for your own Pi. Update CortexKit to use it here."]);
  assert.ok(pi.session.getActiveToolNames().includes("aft_search"));
});

test("a chat that has begun keeps the tools that it has", async () => {
  const pi = await start({ away: true });
  pi.replies("hello");
  await pi.session.prompt("Hi");
  const again = await start({ home: pi.home, manager: () => SessionManager.open(pi.manager.getSessionFile()!, pi.sessions) });
  assert.ok(!again.session.getActiveToolNames().includes("grep"));
});

test("the module gets Pi's models and a task's answer, and the chat stays as it is", async (t) => {
  withoutProviderCredentials(t);
  const pi = await start();
  const { models: [first] } = await pi.ask("models", {}) as { models: [{ provider: string; model: string }] };
  assert.deepEqual([first.provider, first.model], ["faux", "model"]);
  pi.replies("A summary.");
  const before = pi.manager.getEntries().length;
  const entry = { provider: "faux", model: "model", sign_in: { names: "provider", name: "faux" } };
  const answer = await pi.ask("task", { task_id: "t1", conversation: "c1", entry, system: "You write summaries.", messages: [{ role: "user", text: "Sum this up." }], max_output_tokens: 100, ms: 1_000 }) as Observed;
  assert.deepEqual([answer.state, answer.text, pi.requests[0]!.texts, pi.requests[0]!.tools.size], ["done", "A summary.", ["Sum this up."], 0]);
  assert.deepEqual(await pi.ask("task_ended", { conversation: "c1" }), {});
  assert.equal(pi.manager.getEntries().length, before);
});

test("beside one of the replaced extensions and in a Fonso's process it leaves everything alone", async () => {
  const beside = await start({ others: [(pi) => pi.registerCommand("ctx-status", { handler: async () => {} })] });
  const managed = await start({ env: { THALAMUS_HOLDER_LINK: "x" } });
  for (const pi of [beside, managed]) {
    pi.replies("hello");
    await pi.session.prompt("Hi");
    assert.deepEqual([pi.sent, pi.errors, pi.requests[0]!.texts], [[], [], ["Hi"]]);
    assert.ok(!pi.session.getActiveToolNames().includes("aft_search"));
  }
  assert.match(beside.said[0]!, /@cortexkit\/pi-magic-context\) is still in your Pi settings/);
  assert.deepEqual(managed.said, []);
});

test("an old extension that leaves its work to this one doesn't count", async () => {
  const marks = globalThis as Record<symbol, Set<string> | undefined>;
  const aside = Symbol.for("cortexkit.steps-aside/v1");
  marks[aside] = new Set(["@cortexkit/aft-pi"]);
  try {
    const pi = await start({ others: [(host) => host.registerCommand("aft-status", { handler: async () => {} })] });
    pi.replies("hello");
    await pi.session.prompt("Hi");
    assert.notEqual(pi.sent.length, 0);
    assert.deepEqual(pi.said, []);
  } finally { delete marks[aside]; }
});

test("the view's requests, the clean reply and the module's compaction entry stand in Pi's own file", async () => {
  const pi = await start();
  pi.replies("one", "§9§ two", "three");
  await pi.session.prompt("first");
  await settle();
  const reply = () => pi.manager.getBranch().filter((entry) => entry.type === "message" && entry.message.role === "assistant").at(-1)!;
  pi.module.cut = reply().id;
  pi.module.version = 2;
  pi.module.marker = "marker-1";
  await pi.ask("chat_changed", { session_id: pi.manager.getSessionId() });
  await pi.session.prompt("second");
  await settle();
  assert.deepEqual(pi.requests[1]!.texts, ["Summary 2", "§3§ second"]);
  assert.equal((reply() as Observed).message.content[0].text, "two");
  assert.equal(pi.module.asked[1]!.compacts_at, 180_000);
  pi.replies("three");
  await pi.session.prompt("third");
  const marker = pi.manager.getBranch().find((entry) => entry.type === "compaction") as Observed;
  assert.equal(marker.summary, "Summary 2");
  assert.equal(marker.details.thalamus_marker, "marker-1");
  assert.equal(pi.manager.getEntry(marker.firstKeptEntryId)!.type, "message");
  assert.deepEqual(pi.requests[2]!.texts.slice(0, 2), ["Summary 2", "§3§ second"]);
  assert.deepEqual(pi.errors, []);
});

test("the person's /compact takes the view's summary and asks no model", async () => {
  const pi = await start();
  pi.replies(...["one", "two", "three"].map((text) => fauxText(`${text} ${"word ".repeat(30_000)}`)));
  for (const prompt of ["first", "second", "third"]) await pi.session.prompt(prompt);
  pi.module.cut = pi.manager.getBranch().filter((entry) => entry.type === "message")[1]!.id;
  const result = await pi.session.compact();
  assert.equal(result.summary, "Summary 1");
  assert.equal(pi.requests.length, 3);
});

test("the module hears when the person writes into the running turn", async () => {
  let meanwhile: (() => Promise<void>) | undefined;
  const pi = await start({ others: [(api) => { api.on("context", async () => { const now = meanwhile; meanwhile = undefined; await now?.(); }); }] });
  pi.replies("one", "two", "three", "four");
  const written = () => pi.sent.filter(({ params }) => params?.person_wrote === true).map(({ params }) => params);
  await pi.session.prompt("Hi");
  meanwhile = () => pi.session.prompt("After that, this", { streamingBehavior: "followUp" });
  await pi.session.prompt("Go on");
  assert.deepEqual(written(), []);
  meanwhile = () => pi.session.prompt("Stop waiting", { streamingBehavior: "steer" });
  await pi.session.prompt("And on");
  assert.deepEqual(written(), [{ session_id: pi.manager.getSessionId(), person_wrote: true }]);
  assert.deepEqual(pi.errors, []);
});

test("a chat without a file gets the tools, and Pi looks after its history", async () => {
  const pi = await start({ manager: (cwd) => SessionManager.inMemory(cwd) });
  pi.replies("hello");
  await pi.session.prompt("Hi");
  await settle();
  assert.deepEqual(pi.sent.find(({ method }) => method === "personal.open")!.params, { session_id: pi.manager.getSessionId(), compacts: true, first: true });
  assert.ok(!pi.paths().includes("/own/step"));
  assert.match(pi.requests[0]!.system, /Use the tools\.$/);
});

test("a reload closes the chat and opens it again", async () => {
  const pi = await start();
  pi.replies("hello", "again");
  await pi.session.prompt("Hi");
  await settle();
  pi.sent.length = 0;
  await pi.session.reload();
  await pi.session.prompt("Once more");
  const methods = pi.sent.map(({ method }) => method);
  assert.equal(methods[0], "personal.closed");
  assert.equal(methods.filter((method) => method === "personal.attach").length, 1);
  assert.deepEqual(pi.errors, []);
});

test("Pi's usual folders are one store, and a folder of the person's own is another", () => {
  const agent = join("/home", "me", ".pi", "agent");
  for (const dir of [join(agent, "sessions", "--work-a--"), join(agent, "sessions"), ""]) assert.equal(storeOf(agent, dir).sessions, join(agent, "sessions"));
  for (const dir of [join("/work", "chats"), join(agent, "sessions-old"), join(agent)]) assert.equal(storeOf(agent, dir).sessions, dir);
});

test("the extension names the version that it is released with", async () => {
  const cargo = await readFile(join(here, "../../../crates/thalamus-harness-module/Cargo.toml"), "utf8");
  assert.equal(VERSION, /^version = "([^"]+)"/m.exec(cargo)![1]);
});
