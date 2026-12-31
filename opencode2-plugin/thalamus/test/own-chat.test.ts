// Model requests of a chat in a person's own OpenCode (own/chat.ts). A small stand-in for
// OpenCode keeps the chat's rows and hands over the messages it would build from them, and
// one for the module keeps a view of the chat and numbers its parts.
import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { SessionContext, StoredRow } from "../host.ts";
import { createPatience } from "../own/patience.ts";
import { createOwnChats, SUMMARIZED, VIEW_STALE } from "../own/chat.ts";
import { replaceFile } from "../own/replace.ts";
import { createSavedViews } from "../own/saved.ts";
import type { SavedViews } from "../own/saved.ts";
import type { OwnCall, OwnRenderedBody, OwnStep, OwnStepBody } from "../own/wire.ts";
import type { Message } from "../render.ts";
import { restoreRow } from "../restore.ts";
import type { PlanItem } from "../wire.ts";
import { fake } from "./fakes.ts";

const CHAT = "ses_own1";
const OPUS = { providerID: "anthropic", id: "claude-opus-5-6" };
const GPT = { providerID: "openai", id: "gpt-6.3" };
type Row = StoredRow & { id: string };

// The chat as OpenCode stores it.
class App {
  rows: Row[] = [];
  reads = 0;
  model = OPUS;
  private next = 1;
  private id = (kind: string) => `msg_${kind}${String(this.next++).padStart(3, "0")}`;

  prompt(text: string) {
    const id = this.id("u");
    this.rows.push(fake<Row>({ id, type: "user", text, time: { created: this.next } }));
    return id;
  }
  // A reply that calls a tool and has its result.
  tool(text: string, output: string) {
    const id = this.id("a");
    const content = [{ type: "text", text }, {
      type: "tool", id: `call_${id}`, name: "read", state: { status: "completed", input: { path: "a" }, content: [{ type: "text", text: output }], metadata: {} },
    }];
    this.rows.push(fake<Row>({ id, type: "assistant", model: this.model, content, time: { created: this.next, completed: this.next } }));
    return id;
  }
  reply(text: string, reasoning?: string) {
    const id = this.id("a");
    const content = [...(reasoning === undefined ? [] : [{ type: "reasoning", text: reasoning }]), { type: "text", text }];
    this.rows.push(fake<Row>({ id, type: "assistant", model: this.model, content, time: { created: this.next, completed: this.next } }));
    return id;
  }
  // A note that OpenCode writes itself, such as a changed AGENTS.md.
  note(text: string) {
    this.rows.push(fake<Row>({ id: this.id("s"), type: "system", text, time: { created: this.next } }));
  }
  marker(summary: string) {
    const id = this.id("c");
    this.rows.push(fake<Row>({ id, type: "compaction", summary, time: { created: this.next } }));
    return id;
  }
  // OpenCode loads a chat from its newest compaction marker on.
  loaded() {
    const from = this.rows.findLastIndex((row) => row.type === "compaction");
    return this.rows.slice(Math.max(0, from));
  }
  request(): SessionContext {
    const messages = this.loaded().flatMap((row): Message[] => (row.type === "compaction"
      ? [fake<Message>({ id: row.id, role: "user", content: [{ type: "text", text: (row as { summary?: string }).summary }] })]
      : restoreRow(row, this.model as SessionContext["model"], "handed", "2.3.0")));
    return fake<SessionContext>({
      sessionID: CHAT, model: this.model, system: [{ type: "text", text: "You are OpenCode." }], messages,
      tools: { read: { description: "the app's", input: {} } }, options: { temperature: 1 },
    });
  }
  compacted: { sessionID: string; id?: string; delivery?: string }[] = [];
  session = {
    context: async () => { this.reads++; return this.loaded(); },
    compact: async (input: { sessionID: string; id?: string; delivery?: string }) => { this.compacted.push(input); return undefined as never; },
  };
}

// The module: a view that cuts the chat after `cut`, with a summary in place of what it cut.
class Module {
  guidance = "Use the tools.";
  asked: OwnStepBody[] = [];
  reports: OwnRenderedBody[] = [];
  history: "app" | "view" = "view";
  head: Extract<OwnStep, { history: "app" }>["head"];
  cut: string | undefined;
  version = 1;
  away = false;
  hangs = false;
  acts = true;
  short = true;
  // A marker the module waits for.
  wants: string | undefined;
  private app: App;
  constructor(app: App) { this.app = app; }

  private items(): { items: PlanItem[]; last: number; through: string | undefined } {
    let tag = 0;
    let through: string | undefined;
    const items: PlanItem[] = [];
    const cut = this.app.rows.findIndex((row) => row.id === this.cut);
    if (cut >= 0) items.push({ item: "insert", id: "summary", role: "user", texts: [`Summary ${this.version}`] });
    this.app.rows.forEach((row, index) => {
      if (row.type === "compaction") return;
      const parts = row.type === "user" ? [{ id: "text", tag: ++tag, prefix: true }]
        : ((row as { content?: { type: string }[] }).content ?? []).flatMap((item, at) =>
          (item.type === "reasoning" ? [] : [{ id: String(at), tag: ++tag, prefix: true }]));
      through = row.id;
      if (index > cut) items.push({ item: "entry", mid: row.id, parts });
    });
    return { items, last: tag, through };
  }
  call: OwnCall = (async (path: string, body: unknown, ms: number) => {
    if (this.hangs && path !== "/own/step/rendered") {
      await new Promise((resolve) => setTimeout(resolve, ms));
      throw new Error("no answer");
    }
    if (this.away) throw new Error("the service is away");
    if (path === "/own/step/rendered") {
      this.reports.push(body as OwnRenderedBody);
      const marker = this.wants;
      this.wants = undefined;
      return marker === undefined ? {} : { marker };
    }
    if (path === "/own/rows") {
      const { marker } = body as { marker: string };
      const cut = this.app.rows.findIndex((row) => row.id === this.cut);
      const at = this.app.rows.findIndex((row) => row.id === marker);
      return { row_texts: this.app.rows.slice(cut + 1, at).filter((row) => row.type !== "compaction").map((row) => JSON.stringify(row)) };
    }
    if (path === "/own/marker") return { summary: `Summary ${this.version}`, keep: this.app.rows[this.app.rows.findIndex((row) => row.id === this.cut) + 1]?.id, checkpoint: { through: this.cut } };
    assert.equal(path, "/own/step");
    const asked = body as OwnStepBody;
    this.asked.push(asked);
    if (this.history === "app") return { history: "app", guidance: this.guidance, ...(this.head ? { head: this.head } : {}) } satisfies OwnStep;
    const { items, last, through } = this.items();
    const answer: Extract<OwnStep, { history: "view" }> = {
      history: "view", guidance: "Use the tools. Numbers name parts.", generation: 1, asks: { act: this.acts }, view_version: this.version, render_epoch: 7,
    };
    if (this.short && asked.held?.view === this.version) return { ...answer, held: { same: true, tail: [] } };
    return { ...answer, plan: { items, drop: {}, last_tag: last, ...(through === undefined ? {} : { through }) } };
  }) as OwnCall;
}

// The plugin reports and saves after the request has gone: both begin with the next timers.
async function settle() {
  for (let turn = 0; turn < 3; turn++) await new Promise((resolve) => setTimeout(resolve, 1));
  await Promise.all(disks.map((disk) => disk.settled()));
}
const disks: SavedViews[] = [];
async function folder() { return mkdtemp(join(tmpdir(), "own-chat-")); }

async function setup() {
  const app = new App();
  const module = new Module(app);
  const dir = await folder();
  const errors: string[] = [];
  const disk = () => {
    const saved = createSavedViews(dir);
    disks.push(saved);
    return saved;
  };
  const plugin = () => createOwnChats({
    call: module.call, saved: disk(), waits: { step: 400, first: 500, silent: 5, marker: 400 },
    onError: (error) => errors.push((error as Error).message),
  });
  return { app, module, dir, errors, plugin, chats: plugin() };
}
const texts = (event: SessionContext) => (event.messages as readonly Message[]).map((message) =>
  (message.content as { type: string; text?: string; result?: { value?: unknown } }[])
    .map((part) => part.text ?? (part.type === "tool-result" ? JSON.stringify(part.result?.value) : part.type)).join(" | "));

async function send(chats: { context(ctx: unknown, event: SessionContext): Promise<void> }, app: App) {
  const event = app.request();
  await chats.context({ session: app.session }, event);
  await settle();
  return event;
}

// A chat with a view: two cut messages, two kept ones and a new prompt.
function talked(app: App, module: Module) {
  app.prompt("old question");
  module.cut = app.reply("old answer");
  app.prompt("question");
  app.tool("looking", "content of a");
}

test("the request keeps the app's system text, tools and options, and carries the view", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const before = app.request();
  const event = await send(chats, app);
  assert.deepEqual(event.system, [...before.system, { type: "text", text: "Use the tools. Numbers name parts." }]);
  assert.deepEqual(event.tools, before.tools);
  assert.deepEqual(event.options, before.options);
  assert.deepEqual(texts(event), ["Summary 1", "§3§ question", "§4§ looking | tool-call", '"§5§ content of a"']);
  assert.equal(module.asked[0]!.newest, app.rows.at(-1)!.id);
  assert.deepEqual(module.reports.map(({ went, view_version, differ }) => ({ went, view_version, differ })), [{ went: "full", view_version: 1, differ: undefined }]);
});

test("a request after a tool result asks nobody and sends the earlier messages as the same objects", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const first = await send(chats, app);
  const reads = app.reads;
  app.tool("one more", "content of b");
  const second = await send(chats, app);
  assert.equal(module.asked.length, 1);
  assert.equal(app.reads, reads);
  assert.equal(module.reports.at(-1)!.went, "joined");
  first.messages.forEach((message, index) => assert.equal(second.messages[index], message));
  assert.deepEqual(texts(second).slice(-2), ["§6§ one more | tool-call", '"§7§ content of b"']);
  assert.equal(second.system.length, 2);
});

test("a new prompt asks, and so does the next request once the module says that something waits", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  await send(chats, app);
  app.reply("done");
  app.prompt("next question");
  await send(chats, app);
  assert.equal(module.asked.length, 2);
  assert.ok(module.asked[1]!.held);
  app.tool("a", "b");
  module.version = 2;
  chats.changed(CHAT);
  const event = await send(chats, app);
  assert.equal(module.asked.length, 3);
  assert.equal(texts(event)[0], "Summary 2");
});

test("without the service a running app goes on with the view it has", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const first = await send(chats, app);
  module.away = true;
  app.reply("done");
  app.prompt("next question");
  const event = await send(chats, app);
  first.messages.forEach((message, index) => assert.equal(event.messages[index], message));
  assert.deepEqual(texts(event).slice(-2), ["§6§ done", "§7§ next question"]);
  assert.equal(event.system.length, 2);
  module.away = false;
  app.tool("a", "b");
  await send(chats, app);
  assert.equal(module.asked.length, 2, "it asks again as soon as the service is back");
  assert.equal(module.reports.at(-1)!.kept, undefined);
});

for (const marked of [false, true]) {
  test(`without the service an app that was started again sends what it would have sent, ${marked ? "with" : "without"} a compaction marker`, async () => {
    const { app, module, chats, plugin } = await setup();
    talked(app, module);
    if (marked) {
      app.marker("Summary 1");
      app.prompt("after the marker");
    }
    await send(chats, app);
    module.away = true;
    app.reply("done", marked ? undefined : "a thought that nobody signed");
    app.prompt("next question");
    const running = await send(chats, app);
    const again = await send(plugin(), app);
    assert.deepEqual(again.messages, running.messages);
    assert.deepEqual(again.system, running.system);
    assert.equal(texts(again)[0], "Summary 1");
    assert.ok(texts(again).includes("§3§ question"));
    assert.ok(!texts(again).some((text) => text.includes("nobody signed")));
  });
}

test("a view that no longer fits is never put on the request", async () => {
  for (const marked of [false, true]) {
    const { app, module, chats, plugin } = await setup();
    talked(app, module);
    if (marked) app.marker("Summary 1");
    const last = app.prompt("a last word");
    await send(chats, app);
    module.away = true;
    // The person took the last message back and wrote another one.
    app.rows = app.rows.filter((row) => row.id !== last);
    app.prompt("something else");
    for (const which of [chats, plugin()]) {
      const event = app.request();
      const before = app.request();
      const sending = which.context({ session: app.session }, event);
      if (marked) {
        // The marker's text is the chat's summary, so OpenCode's own request is short.
        await sending;
        assert.deepEqual(event, before);
      } else {
        await assert.rejects(sending, (error: Error & { code?: string }) => error.code === VIEW_STALE && /Start CortexKit/.test(error.message));
        assert.deepEqual(event, before);
      }
    }
  }
});

test("a chat that never had a view goes out as the app built it when nobody answers", async () => {
  const { app, module, chats, errors } = await setup();
  module.away = true;
  app.prompt("hello");
  const before = app.request();
  assert.deepEqual(await send(chats, app), before);
  assert.equal(errors.length, 1);
});

test("messages for the front of a history that the app keeps stay there until the module takes them back", async () => {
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

test("a chat whose history the app keeps is only given the guidance, and is asked about once for each prompt", async () => {
  const { app, module, chats } = await setup();
  module.history = "app";
  app.prompt("hello");
  const before = app.request();
  const event = await send(chats, app);
  assert.deepEqual(event.messages, before.messages);
  assert.equal(event.system.at(-1)!.text, "Use the tools.");
  app.tool("a", "b");
  await send(chats, app);
  assert.equal(module.asked.length, 1);
  assert.equal(app.reads, 0);
  app.reply("done");
  app.prompt("again");
  module.guidance = "Keep `bash` for shell facts.";
  // It names the tools as this app does.
  assert.equal((await send(chats, app)).system.at(-1)!.text, "Keep `shell` for shell facts.");
  assert.equal(module.asked.length, 2);
});

test("a module that doesn't answer holds up one request, and the ones after it only briefly", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  await send(chats, app);
  module.hangs = true;
  const took: number[] = [];
  for (const text of ["one", "two", "three"]) {
    app.reply("done");
    app.prompt(text);
    const event = app.request();
    const began = performance.now();
    await chats.context({ session: app.session }, event);
    took.push(performance.now() - began);
    assert.equal(texts(event)[0], "Summary 1");
  }
  assert.ok(took[0]! >= 390, `${took}`);
  assert.ok(took[1]! < 300 && took[2]! < 300, `${took}`);
});

test("reasoning that Anthropic didn't sign stays out when the person changes the model", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  app.model = GPT;
  app.reply("from the other model", "its private thought");
  app.prompt("go on");
  app.model = OPUS;
  const event = await send(chats, app);
  assert.ok(texts(event).includes("§6§ from the other model"));
  assert.ok(!JSON.stringify(event.messages).includes("private thought"));
});

test("a request takes the marker's older rows from the module, and counting agrees with its numbers", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  app.marker("Summary 1");
  app.prompt("after the marker");
  const event = await send(chats, app);
  assert.deepEqual(texts(event), ["Summary 1", "§3§ question", "§4§ looking | tool-call", '"§5§ content of a"', "§6§ after the marker"]);
  assert.equal(module.reports[0]!.differ, undefined);
});

test("the app's own notes stay in the request", async () => {
  const { app, module, chats, plugin } = await setup();
  talked(app, module);
  app.note("AGENTS.md says: use tabs");
  app.prompt("next");
  assert.ok(texts(await send(chats, app)).includes("AGENTS.md says: use tabs"));
  app.reply("done");
  app.note("AGENTS.md says: use spaces");
  app.prompt("and now?");
  const running = await send(chats, app);
  assert.deepEqual(texts(running).slice(-3), ["§7§ done", "AGENTS.md says: use spaces", "§8§ and now?"]);
  module.away = true;
  assert.deepEqual((await send(plugin(), app)).messages, running.messages);
});

test("the saved view is private, is replaced by a newer one, and goes with the chat", async () => {
  const { app, module, chats, dir } = await setup();
  talked(app, module);
  await send(chats, app);
  const file = join(dir, `${CHAT}.json`);
  if (process.platform !== "win32") {
    assert.equal((await stat(file)).mode & 0o777, 0o600);
    assert.equal((await stat(dir)).mode & 0o777, 0o700);
  }
  module.version = 2;
  chats.changed(CHAT);
  await send(chats, app);
  assert.equal(JSON.parse(await readFile(file, "utf8")).view, 2);
  await chats.forget(CHAT);
  await assert.rejects(stat(file));
});

test("two copies of the plugin can save the same chat at once", async () => {
  const dir = await folder();
  const view = (generation: number) => ({ generation, view: null, epoch: 1, plan: { items: [], drop: {}, last_tag: 0 }, guidance: undefined, marker: null, below: [] });
  const writers = [createSavedViews(dir), createSavedViews(dir)];
  for (let round = 0; round < 20; round++) await Promise.all(writers.map((saved, i) => saved.write("ses_1", view(2 * round + i), 1)));
  assert.deepEqual((await readdir(dir)).filter((name) => name.endsWith(".part")), []);
  assert.ok((await writers[0]!.read("ses_1"))!.generation >= 38);
});

test("an older answer never takes the place of a newer one, whichever window writes last", async () => {
  const dir = await folder();
  const view = (generation: number) => ({ generation, view: null, epoch: 1, plan: { items: [], drop: {}, last_tag: 0 }, guidance: undefined, marker: null, below: [] });
  const [one, two] = [createSavedViews(dir), createSavedViews(dir)];
  const generation = async () => (await one.read("a"))?.generation;
  await one.write("a", view(2), 200);
  await two.write("a", view(1), 100);
  assert.equal(await generation(), 2);
  // An answer that gave the history to the app counts by the same rule.
  await two.giveBack("a", 150);
  assert.equal(await generation(), 2);
  await two.giveBack("a", 300);
  assert.equal(await generation(), undefined);
  await one.write("a", view(2), 200);
  assert.equal(await generation(), undefined);
  await one.write("a", view(4), 400);
  assert.equal(await generation(), 4);
  assert.equal(await one.read("a", 500), undefined, "the note of a later answer isn't written yet");
  // The computer's clock was set back.
  await one.write("a", view(5), Date.now() + 60_000);
  await one.write("a", view(6), 600);
  assert.equal(await generation(), 6);
  await one.giveBack("never", 1);
  assert.deepEqual(await readdir(dir), ["a.json"]);
});

test("a history that the module gave back to the app stays the app's when nobody answers", async () => {
  const { app, module, chats, plugin } = await setup();
  talked(app, module);
  await send(chats, app);
  app.reply("done");
  app.prompt("next");
  module.history = "app";
  await send(chats, app);
  module.away = true;
  app.reply("done again");
  app.prompt("and now?");
  for (const which of [chats, plugin()]) {
    const sent = texts(await send(which, app));
    assert.equal(sent[0], "old question");
    assert.equal(sent.at(-1), "and now?");
  }
});

test("Windows refuses to replace a file that is open elsewhere, and a moment later the plugin does it", async () => {
  const refused = (code: string) => Object.assign(new Error(code), { code });
  let tries = 0;
  const busy = (times: number, code = "EPERM") => async () => { if (++tries <= times) throw refused(code); };
  await replaceFile("part", "file", "win32", busy(2));
  assert.equal(tries, 3);
  tries = 0;
  await assert.rejects(replaceFile("part", "file", "win32", busy(9, "ENOSPC")), { code: "ENOSPC" });
  await assert.rejects(replaceFile("part", "file", "linux", busy(9)), { code: "EPERM" });
  assert.equal(tries, 2, "no other fault passes by itself");
});

test("a view that is too large isn't saved, and an id that isn't plain names no file", async () => {
  const dir = await folder();
  const view = { generation: 1, view: 1, epoch: 7, plan: { items: [], drop: {}, last_tag: 0 }, guidance: undefined, marker: null, below: ["x".repeat(200)] };
  const small = createSavedViews(dir, 100);
  await small.write("a", view, 1);
  assert.ok((await stat(join(dir, "a.json"))).size <= 100);
  // The chat had a view, so it isn't taken for one that never had any.
  await assert.rejects(small.read("a"), { code: "cortexkit_view_unreadable" });
  const saved = createSavedViews(dir);
  await saved.write("../outside", view, 1);
  assert.equal(await saved.read("../outside"), undefined);
  await saved.write("a", view, 1);
  assert.deepEqual((await saved.read("a"))!.below, view.below);
});

test("a chat whose saved view is damaged isn't sent in full while nobody answers", async () => {
  const { app, module, chats, plugin, dir } = await setup();
  talked(app, module);
  await send(chats, app);
  await writeFile(join(dir, `${CHAT}.json`), "{\"format\":1,\"vi");
  app.reply("done");
  app.prompt("next");
  module.away = true;
  await assert.rejects(send(plugin(), app), { code: VIEW_STALE });
  // From a marker on, the app's own messages are short and complete.
  app.marker("everything so far");
  app.prompt("again");
  const event = await send(plugin(), app);
  assert.deepEqual(texts(event), ["everything so far", "again"]);
});

test("each question names itself and its time, and a report names the question whose answer was used", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  await send(chats, app);
  assert.equal(module.asked[0]!.wait_ms, 500);
  assert.equal(module.reports[0]!.request, module.asked[0]!.request);
  app.reply("done");
  app.prompt("next");
  chats.changed(CHAT);
  module.hangs = true;
  await send(chats, app);
  module.hangs = false;
  await send(chats, app);
  // The first of the two went out without an answer, so it counts for no question.
  const [first, second] = module.reports.slice(-2);
  assert.deepEqual([first!.kept, first!.request], [true, undefined]);
  assert.deepEqual([second!.kept, second!.request], [undefined, module.asked.at(-1)!.request]);
  assert.notEqual(second!.request, module.reports[0]!.request);
});

test("a marker that the module waits for is written once, after the turn", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  module.wants = "msg_marker1";
  await send(chats, app);
  app.tool("a", "b");
  await send(chats, app);
  assert.deepEqual(app.compacted, []);
  await chats.turnEnded({ session: app.session } as never, CHAT);
  const marker = (id: string) => ({ sessionID: CHAT, id, delivery: "queue" });
  assert.deepEqual(app.compacted, [marker("msg_marker1")]);
  await chats.turnEnded({ session: app.session } as never, CHAT);
  assert.equal(app.compacted.length, 1);

  // The person switched Magic Context off during the turn, so the module no longer wants it.
  module.wants = "msg_marker2";
  app.prompt("next");
  await send(chats, app);
  module.away = true;
  await chats.turnEnded({ session: app.session } as never, CHAT);
  module.away = false;
  await chats.turnEnded({ session: app.session } as never, CHAT);
  assert.equal(app.compacted.length, 1);
});

test("the app's compaction shows a sentence, and the model gets the module's summary with what follows it", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  const compaction = async () => {
    const event = fake<Parameters<typeof chats.compaction>[1]>({ sessionID: CHAT });
    await chats.compaction({ session: app.session }, event);
    return event.result;
  };
  const first = (await compaction())!;
  assert.equal(first.summary, SUMMARIZED);
  assert.equal(first.metadata!.keepID, null);
  const recent = first.metadata!.recent as string;
  assert.equal(recent, "Summary 1\n\n[User]: question\n\n[Assistant]: looking\n[Assistant tool call]: read({\"path\":\"a\"})\n[Tool result]: content of a");

  // Messages that the next summary keeps can stand before the marker that OpenCode loads from.
  app.marker(first.summary);
  app.prompt("later");
  const again = (await compaction())!.metadata!.recent as string;
  assert.equal(again, `${recent}\n\n[User]: later`);

  module.away = true;
  assert.equal(await compaction(), undefined);
});

test("the summary of a compaction waits out a restart of the service, and no longer", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let at = 0;
  let asked = 0;
  let back = 3;
  const patience = createPatience({ marker: 2_000 }, () => at);
  const ask = async () => {
    if (asked++ < back) throw Object.assign(new Error("the service is away"), { unsent: true });
    return "ours";
  };
  const pass = async () => {
    await new Promise(setImmediate);
    at += 500;
    t.mock.timers.tick(500);
    await new Promise(setImmediate);
  };
  const summary = patience.summary(ask);
  for (let i = 0; i < 3; i += 1) await pass();
  assert.deepEqual([await summary, asked], ["ours", 4]);

  [asked, back] = [0, Infinity];
  const lost = assert.rejects(patience.summary(ask), /away/);
  for (let i = 0; i < 4; i += 1) await pass();
  await lost;
  assert.equal(asked, 4);

  // The service may be at work on this one, and has had all of its time.
  asked = 0;
  await assert.rejects(patience.summary(async () => { asked += 1; throw new Error("no answer"); }), /no answer/);
  assert.equal(asked, 1);

  // Switched off stays switched off, so the app's own summary needn't wait.
  asked = 0;
  await assert.rejects(patience.summary(async () => { asked += 1; throw Object.assign(new Error("switched off"), { code: "personal_chats_off", unsent: true }); }), /switched off/);
  assert.equal(asked, 1);

  // The restart came while the service was reading the summary.
  asked = 0;
  const cut = patience.summary(async () => {
    if (asked++ === 0) throw Object.assign(new Error("the route closed"), { code: "route_closed", cut: true });
    return "ours";
  });
  await pass();
  assert.deepEqual([await cut, asked], ["ours", 2]);
});

test("a compaction whose messages can't be read still holds the whole summary", async () => {
  const { app, module, chats, errors } = await setup();
  talked(app, module);
  const event = fake<Parameters<typeof chats.compaction>[1]>({ sessionID: CHAT });
  await chats.compaction({ session: { ...app.session, context: async () => [] } }, event);
  assert.equal(event.result!.summary, "Summary 1");
  assert.equal(event.result!.metadata!.keepID, app.rows[2]!.id);
  assert.equal(errors.length, 1);
});

test("a compaction that only the module wanted never becomes a summary that a model writes", async () => {
  const { app, module, chats } = await setup();
  talked(app, module);
  module.wants = "msg_marker1";
  await send(chats, app);
  await chats.turnEnded({ session: app.session } as never, CHAT);
  const compaction = () => fake<Parameters<typeof chats.compaction>[1]>({ sessionID: CHAT });
  module.away = true;
  // OpenCode shows the error with its stack.
  await assert.rejects(chats.compaction({ session: app.session }, compaction()), { code: "cortexkit_marker_not_needed", stack: "Error: CortexKit no longer needs this compaction. The chat is unchanged." });
  // The next compaction is left to OpenCode again.
  await chats.compaction({ session: app.session }, compaction());
});

test("the module hears the model's limits and that the app compacts by itself", async () => {
  const { app, module, dir, errors } = await setup();
  app.prompt("question");
  const told = (parts: Pick<Parameters<typeof createOwnChats>[0], "limits" | "compacts">) =>
    createOwnChats({ call: module.call, saved: createSavedViews(dir), onError: (error) => errors.push((error as Error).message), ...parts });
  await send(told({ limits: async ({ id }) => ({ context: id.length, output: 5 }), compacts: async () => true }), app);
  const { context, output, compacts } = module.asked.at(-1)!;
  assert.deepEqual([context, output, compacts], [OPUS.id.length, 5, true]);
  const failing = async () => { throw new Error("unreadable"); };
  await send(told({ limits: failing, compacts: failing }), app);
  const silent = module.asked.at(-1)!;
  assert.deepEqual([silent.context, silent.output, silent.compacts, errors.length], [undefined, undefined, undefined, 2]);
});

test("a fault of the plugin's own leaves the request as the app built it, unless that is the whole of a summarized chat", async () => {
  const broken = async (): Promise<never> => { throw new Error("the view library is missing"); };
  const faulty = (call: OwnCall, dir: string) => createOwnChats({ call, saved: createSavedViews(dir), clean: broken, waits: { step: 400, first: 500, silent: 5, marker: 400 } });
  const { app, module, dir } = await setup();
  talked(app, module);
  await assert.rejects(send(faulty(module.call, dir), app), { code: VIEW_STALE });
  app.marker("Summary 1");
  app.prompt("and now?");
  const before = app.request();
  const event = await send(faulty(module.call, dir), app);
  assert.deepEqual([event.messages, event.system], [before.messages, before.system]);

  const plain = await setup();
  plain.app.prompt("question");
  const throwing = createOwnChats({ call: plain.module.call, saved: { ...createSavedViews(plain.dir), read: async () => undefined }, now: () => { throw new Error("no clock"); } });
  const untouched = await send(throwing, plain.app);
  assert.deepEqual(texts(untouched), ["question"]);
});
