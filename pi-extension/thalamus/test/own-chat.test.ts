// Model requests of a chat in a person's own Pi (own/chat.ts), on Pi's own session manager.
// A small stand-in for the module keeps a view of the chat and numbers its parts.
import assert from "node:assert/strict";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { convertToLlm, sessionEntryToContextMessages, SessionManager } from "@earendil-works/pi-coding-agent";
import type { AgentMessage, SessionEntry } from "../host.ts";
import { createOwnChats, stopped, VIEW_STALE } from "../own/chat.ts";
import type { Asker, OwnChats } from "../own/chat.ts";
import { createSavedViews } from "../own/saved.ts";
import type { SavedViews } from "../own/saved.ts";
import { fake } from "./fakes.ts";
import { Module } from "./own-module.ts";

const here = dirname(fileURLToPath(import.meta.url));

test("both plugins hold the same copy of the files they share", async () => {
  for (const name of ["saved.ts", "patience.ts", "running.ts", "link.ts", "service.ts", "place.ts", "tasks.ts", "address.ts", "log.ts", "replace.ts"]) {
    assert.equal(await readFile(join(here, "../own", name), "utf8"),
      await readFile(join(here, "../../../opencode2-plugin/thalamus/own", name), "utf8"), name);
  }
});

const usage = { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };
const text = (value: string) => [{ type: "text", text: value }];

// The chat as Pi keeps it.
class App {
  manager = SessionManager.inMemory("/tmp");
  model = { provider: "anthropic", id: "claude-opus-5-6", contextWindow: 200_000, maxTokens: 64_000 };
  private at = 1;
  private add = (message: object) => this.manager.appendMessage(fake({ timestamp: this.at++, ...message }));
  prompt = (value: string) => this.add({ role: "user", content: text(value) });
  reply = (value: string, more: object[] = []) => this.add({ role: "assistant", content: [...text(value), ...more],
    api: "anthropic-messages", provider: this.model.provider, model: this.model.id, usage, stopReason: more.length ? "toolUse" : "stop" });
  // A reply that calls a tool, and its result.
  tool(value: string, output: string) {
    const id = `call_${this.at}`;
    const reply = this.reply(value, [{ type: "toolCall", id, name: "read", arguments: { path: "a" } }]);
    this.add({ role: "toolResult", toolCallId: id, toolName: "read", content: text(output), isError: false });
    return reply;
  }
  get session() { return this.manager.getSessionId(); }
  ctx(): Asker { return fake<Asker>({ sessionManager: this.manager, model: this.model }); }
  messages(): AgentMessage[] { return structuredClone(this.manager.buildSessionContext().messages); }
  entries(): SessionEntry[] { return this.manager.getBranch(); }
}

const disks: SavedViews[] = [];
// The extension reports and saves after the request has gone: both begin with the next timers.
async function settle() {
  for (let turn = 0; turn < 3; turn++) await new Promise((resolve) => setTimeout(resolve, 1));
  await Promise.all(disks.map((disk) => disk.settled()));
}

async function setup() {
  const app = new App();
  const module = new Module(app);
  const dir = await mkdtemp(join(tmpdir(), "own-pi-"));
  const extension = (effort: () => string | undefined = () => undefined) => {
    const saved = createSavedViews(dir);
    disks.push(saved);
    return createOwnChats({ call: module.call, open: module.open, saved, effort, reserve: () => 16_000, helpers: async () => ({ toMessages: sessionEntryToContextMessages }) });
  };
  return { app, module, dir, extension, chats: extension() };
}
// What the model is sent, as text.
const texts = (messages: readonly AgentMessage[]) => convertToLlm(messages as AgentMessage[]).map((message) =>
  (typeof message.content === "string" ? message.content : message.content.map((block) => (block as { text?: string }).text ?? block.type).join(" | ")));
async function send(chats: OwnChats, app: App) {
  const own = app.messages();
  const messages = await chats.context({ messages: own }, app.ctx());
  await settle();
  return messages ?? own;
}
function talked(app: App, module: Module) {
  app.prompt("old question");
  module.cut = app.reply("old answer");
  app.prompt("question");
  app.tool("looking", "content of a");
}

test("the request carries the view, and the guidance follows Pi's own system text", async () => {
  const { app, module, chats } = await setup();
  assert.equal(await chats.guided(app.session, "You are Pi."), "You are Pi.\n\nUse the tools.");
  talked(app, module);
  assert.deepEqual(texts(await send(chats, app)), ["Summary 1", "§3§ question", "§4§ looking | toolCall", "§5§ content of a"]);
  assert.equal(await chats.guided(app.session, "You are Pi."), "You are Pi.\n\nNumbers name parts.");
  assert.equal(module.opened, 1);
  const { leaf, context, compacts_at, output } = module.asked[0]!;
  assert.deepEqual([leaf, context, compacts_at, output], [app.manager.getLeafId(), 200_000, 184_000, 64_000]);
  assert.equal(module.reports[0]!.went, "full");
});

test("a request after a tool result asks nobody and sends the earlier messages as the same objects", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const first = await send(chats, app);
  app.tool("one more", "content of b");
  const second = await send(chats, app);
  assert.equal(module.asked.length, 1);
  first.forEach((message, index) => assert.equal(second[index], message));
  assert.deepEqual(texts(second).slice(-2), ["§6§ one more | toolCall", "§7§ content of b"]);
  app.tool("and one", "content of c");
  module.version = 2;
  chats.changed(app.session);
  assert.equal(texts(await send(chats, app))[0], "Summary 2");
  assert.equal(module.asked.length, 2);
});

test("without the service a running Pi and one that was started again send the same", async () => {
  const { app, module, chats, extension } = await setup();
  talked(app, module);
  const first = await send(chats, app);
  module.away = true;
  app.reply("done");
  app.prompt("next question");
  const running = await send(chats, app);
  first.forEach((message, index) => assert.equal(running[index], message));
  assert.deepEqual(texts(running).slice(-2), ["§6§ done", "§7§ next question"]);
  const again = extension();
  assert.equal(await again.guided(app.session, "You are Pi."), "You are Pi.\n\nNumbers name parts.");
  assert.deepEqual(await send(again, app), running);
  app.tool("a", "b");
  assert.deepEqual(await send(again, app), await send(chats, app));
});

test("a view that no longer fits stops the turn, or leaves Pi its own summary", async () => {
  for (const compacted of [false, true]) {
    const { app, module, chats, extension } = await setup();
    talked(app, module);
    const before = app.manager.getLeafId()!;
    app.prompt("a last word");
    await send(chats, app);
    module.away = true;
    // The person went back and wrote something else.
    app.manager.branch(before);
    if (compacted) app.manager.appendCompaction("Pi's summary", before, 100);
    app.prompt("something else");
    for (const which of [chats, extension()]) {
      const own = app.messages();
      const sending = which.context({ messages: own }, app.ctx());
      if (compacted) assert.equal(await sending, undefined);
      else await assert.rejects(sending, (error: Error & { code?: string }) => error.code === VIEW_STALE);
    }
  }
});

test("a chat whose saved view is damaged isn't sent in full while nobody answers", async () => {
  const { app, module, dir, chats, extension } = await setup();
  talked(app, module);
  await send(chats, app);
  await writeFile(join(dir, `${app.manager.getSessionId()}.json`), "{\"format\":1,\"vi");
  module.away = true;
  await assert.rejects(extension().context({ messages: app.messages() }, app.ctx()), { code: VIEW_STALE });
});

test("each question names itself and its time, and a report names the question whose answer was used", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  await send(chats, app);
  assert.ok(module.asked[0]!.wait_ms > 0);
  assert.equal(module.reports[0]!.request, module.asked[0]!.request);
});

test("what the module has confirmed isn't named again", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const sent = [await send(chats, app)];
  for (let turn = 1; turn < 4; turn++) {
    app.reply(`answer ${turn}`);
    app.prompt(`question ${turn}`);
    sent.push(await send(chats, app));
    const { held } = module.asked[turn]!;
    assert.equal(held!.tail.length, 2, `turn ${turn}`);
    sent[turn - 1]!.forEach((message, index) => assert.equal(sent[turn]![index], message));
  }
  assert.deepEqual(texts(sent.at(-1)!).slice(-3), ["§9§ question 2", "§10§ answer 3", "§11§ question 3"]);
});

test("the thinking level goes with each question to the module", async () => {
  const { app, module, extension } = await setup();
  let level = "high";
  const chats = extension(() => level);
  talked(app, module);
  await send(chats, app);
  level = "low";
  app.reply("done");
  app.prompt("next");
  await send(chats, app);
  assert.deepEqual(module.asked.map(({ variant }) => variant), ["high", "low"]);
});

test("a history that the module gave back to Pi stays Pi's when nobody answers", async () => {
  const { app, module, chats, extension } = await setup();
  talked(app, module);
  await send(chats, app);
  app.reply("done");
  app.prompt("next");
  module.history = "app";
  await send(chats, app);
  module.away = true;
  app.reply("done again");
  app.prompt("and now?");
  for (const which of [chats, extension()]) {
    const sent = texts(await send(which, app));
    assert.deepEqual([sent[0], sent.at(-1)], ["old question", "and now?"]);
  }
});

test("a stopped turn is aborted and tells the person why", () => {
  const told: string[] = [];
  let aborted = 0;
  const ctx = fake<Parameters<typeof stopped>[0]>({ abort: () => { aborted++; }, ui: { notify: (message: string) => told.push(message) } });
  assert.deepEqual(stopped(ctx, Object.assign(new Error("x"), { code: VIEW_STALE })), { messages: [] });
  assert.equal(aborted, 1);
  assert.match(told[0]!, /Start CortexKit/);
});

test("a chat that never had a view goes out as Pi built it when nobody answers", async () => {
  const { app, module, chats } = await setup();
  module.away = true;
  app.prompt("hello");
  assert.equal(await chats.context({ messages: app.messages() }, app.ctx()), undefined);
});

test("messages for the front of a history that Pi keeps stay there until the module takes them back", async () => {
  const { app, module, chats } = await setup();
  module.history = "app";
  module.head = [{ item: "insert", id: "memories", role: "user", texts: ["The project uses SQLite."] }];
  app.prompt("hello");
  assert.deepEqual(texts(await send(chats, app)), ["The project uses SQLite.", "hello"]);
  // First a request that asks the module nothing, then one that gets no answer from it.
  app.tool("a", "b");
  assert.equal(texts(await send(chats, app))[0], "The project uses SQLite.");
  module.away = true;
  app.prompt("again");
  assert.equal(texts(await send(chats, app))[0], "The project uses SQLite.");
  module.away = false;
  module.head = undefined;
  app.prompt("and now?");
  assert.equal(texts(await send(chats, app))[0], "hello");
});

test("a chat whose history Pi keeps is asked about once for each prompt", async () => {
  const { app, module, chats } = await setup();
  module.history = "app";
  app.prompt("hello");
  assert.equal(await chats.context({ messages: app.messages() }, app.ctx()), undefined);
  app.tool("a", "b");
  assert.equal(await chats.context({ messages: app.messages() }, app.ctx()), undefined);
  assert.equal(module.asked.length, 1);
  app.reply("done");
  app.prompt("again");
  assert.equal(await chats.context({ messages: app.messages() }, app.ctx()), undefined);
  assert.equal(module.asked.length, 2);
});

test("the module's summary is offered for Pi's compaction, and Pi makes its own without one", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const { summary, firstKeptEntryId, tokensBefore } = (await chats.compaction(app.manager, 7))!;
  assert.deepEqual([summary, firstKeptEntryId, tokensBefore], ["Summary 1", app.entries()[2]!.id, 7]);
  module.cut = "gone";
  assert.equal(await chats.compaction(app.manager, 7), undefined);
  module.away = true;
  assert.equal(await chats.compaction(app.manager, 7), undefined);
});

test("a number that the model put in front of its reply is taken away before Pi stores it", async () => {
  const { app, module, chats } = await setup();
  const reply = (value: string) => fake<AgentMessage>({ role: "assistant", content: [{ type: "thinking", thinking: "§1§ hm" }, ...text(value)] });
  assert.equal(await chats.cleaned(app.session, reply("§5§ hello")), undefined);
  talked(app, module);
  await send(chats, app);
  assert.deepEqual(await chats.cleaned(app.session, reply("§5§ hello")), reply("hello"));
  assert.equal(await chats.cleaned(app.session, reply("hello")), undefined);
});
