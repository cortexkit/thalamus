// The entry of the plugin in a person's own OpenCode (own/index.ts), its files (own/place.ts)
// and where it looks for the app's chats (own/store.ts). OpenCode and the module are played by
// the test.
import assert from "node:assert/strict";
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, normalize, resolve } from "node:path";
import { test } from "node:test";
import type { SessionContext } from "../host.ts";
import { setupOwn } from "../own/index.ts";
import type { Asked, Route } from "../own/link.ts";
import { createLog } from "../own/log.ts";
import { dataFolder, keptTools, managedProcess, viewsFolder } from "../own/place.ts";
import { compactsByItself, storeOf } from "../own/store.ts";
import { besideOld, standsAside } from "../own/beside.ts";
import type { Words } from "../own/beside.ts";
import { VERSION } from "../own/version.ts";
import { fake } from "./fakes.ts";

const TOOLS = [{ name: "search", description: "Finds code", input_schema: { type: "object", properties: {} } }];
type Listed = { id?: string; source: { type: string; target?: string }; state: { status: string } };

// A person's OpenCode with one project folder.
async function app({ plugins = [] as Listed[], env = {} as NodeJS.ProcessEnv, sessions = {} as Record<string, object | null>, answer = (() => ({})) as (method: string, params: any) => unknown, away = (): boolean => false, hooked = true, apps = [] as string[] } = {}) {
  const home = await mkdtemp(join(tmpdir(), "own-entry-"));
  const hooks = new Map<string, (event: any) => Promise<void>>();
  const offered = new Set<string>();
  const tools = new Map<string, { execute: (input: unknown, context: unknown) => Promise<unknown> }>();
  const decided: string[] = [];
  const sent: { method: string; params: any }[] = [];
  let words: () => Promise<Words> = async () => ({ hints: [] });
  const events: unknown[] = [];
  const inbox = new Map<string, unknown>();
  let wake = () => {};
  let ask: Asked = async () => ({});
  const publish = (event: unknown) => { events.push(event); wake(); };
  const ctx = fake<Parameters<typeof setupOwn>[0]>({
    app: { name: "opencode", version: "2.7.0", channel: "latest" },
    rpc: { register: async (_definition: unknown, handlers: { words: () => Promise<Words> }) => { words = handlers.words; return { dispose: async () => {} }; } },
    location: { directory: "/work/project" },
    plugin: { list: async () => ({ data: plugins }) },
    event: { subscribe: ({ signal }: { signal: AbortSignal }) => ({ async *[Symbol.asyncIterator]() {
      signal.addEventListener("abort", () => wake());
      while (!signal.aborted) {
        while (events.length > 0) yield events.shift();
        await new Promise<void>((resolve) => { wake = resolve; });
      }
    } }) },
    session: {
      hook: async (name: string, callback: (event: any) => Promise<void>) => { hooks.set(name, callback); return { dispose: async () => {} }; },
      create: async () => ({ id: "ses_task" }), remove: async () => {}, list: async () => ({ data: [] }),
      generate: async () => ({ text: "A summary.", tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } }, cost: 0 }),
      context: async () => [], compact: async () => {}, get: async ({ sessionID }: { sessionID: string }) => Object.hasOwn(sessions, sessionID) ? sessions[sessionID] : {},
      synthetic: async (item: { id: string }) => {
        if (!inbox.has(item.id)) inbox.set(item.id, item);
        return inbox.get(item.id);
      },
    },
    tool: { transform: async (callback: (editor: unknown) => void) => {
      callback({ get: (name: string) => apps.includes(name) ? { id: name, name, options: {} } : undefined, remove: (name: string) => offered.delete(name), add: (tool: { name: string; execute: (input: unknown, context: unknown) => Promise<unknown> }) => { offered.add(tool.name); tools.set(tool.name, tool); } });
      return { dispose: async () => offered.clear() };
    } },
    // The person's rules allow everything but one kind of command.
    permission: {
      hook: async (name: string, callback: (event: any) => Promise<void>) => { if (!hooked) throw new Error("no such hook"); hooks.set(name, callback); return { dispose: async () => {} }; },
      assert: async (input: object) => { const event = { ...input, effect: "allow" }; await hooks.get("evaluate")!(event); decided.push(event.effect); },
      list: async () => [],
    },
    agent: { get: async () => ({ location: { directory: "/work/project" }, data: { id: "build", permissions: [
      { action: "*", resource: "*", effect: "allow" }, { action: "shell", resource: "rm *", effect: "deny" }] } }) },
    model: { default: async () => ({ data: undefined }),
      list: async () => ({ data: [{ providerID: "anthropic", id: "claude-opus-5-6", enabled: true, variants: [], cost: [], limit: { context: 200_000, output: 64_000 } }] }) },
    provider: { list: async () => ({ data: [] }) },
    integration: { connection: { active: async () => ({ type: "env", name: "ANTHROPIC_API_KEY" }) } },
  });
  const stop = await setupOwn(ctx, {
    env: { XDG_DATA_HOME: home, XDG_CONFIG_HOME: join(home, "config"), ...env },
    dial: () => async (asked): Promise<Route> => {
      if (away()) throw Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" });
      ask = asked;
      return { get live() { return !away(); }, close() {}, async request(method, params) { sent.push({ method, params }); return answer(method, params); } };
    },
  });
  const request = async (session = "ses_1", tools: Record<string, object> = {}) => {
    const event = { tools, sessionID: session, model: { providerID: "anthropic", id: "claude-opus-5-6" }, system: [{ type: "text", text: "app" }], messages: [{ role: "user", content: [{ type: "text", text: "Hi" }] }] };
    await hooks.get("context")!(fake<SessionContext>(event));
    return event;
  };
  return { home, hooks, offered, tools, decided, sent, words: () => words(), publish, stop, request, inbox, ask: (method: string, params: unknown) => ask(method, params, new AbortController().signal) };
}
const serve = (method: string, { path }: { path?: string }) => method !== "personal.exchange" ? {}
  : path === "/own/tools" ? { tools: TOOLS } : path === "/own/step" ? { history: "app", guidance: "Use search." } : {};
const paths = (sent: { method: string; params: any }[]) => sent.map(({ method, params }) => params?.path ?? method);

test("notices keep their id and text; a staged undo admits nothing", async () => {
  const sessions = { ses_1: { revert: { to: "msg_old" } }, ses_gone: null };
  const oc = await app({ sessions, answer: serve });
  try {
    await oc.request();
    const notice = { session_id: "ses_1", message_id: "msg_notice", text: "Command finished.\n", source: "aft", label: "Notice from Code Tools", start: false };
    assert.deepEqual(await oc.ask("notice", notice), { state: "later" });
    assert.equal(oc.inbox.size, 0);
    Object.assign(sessions.ses_1, { revert: undefined });
    assert.deepEqual(await oc.ask("notice", notice), { state: "in" });
    assert.deepEqual(await oc.ask("notice", notice), { state: "in" });
    assert.deepEqual([...oc.inbox.values()], [{ sessionID: "ses_1", id: "msg_notice", text: notice.text,
      description: notice.label, delivery: "steer", resume: false, metadata: { cortexkit: { id: "msg_notice", source: "aft" } } }]);
    await oc.ask("notice", { ...notice, message_id: "msg_other", start: true });
    assert.equal((oc.inbox.get("msg_other") as { resume: boolean }).resume, true);
    assert.deepEqual(await oc.ask("notice", { ...notice, session_id: "ses_gone" }), { state: "gone" });
  } finally { await oc.stop?.(); }
});

test("a chat gets the tools and the guidance, and the module hears which app this is", async () => {
  const own = await app({ answer: serve });
  assert.deepEqual([...own.offered], ["search"]);
  assert.deepEqual(own.sent[0], { method: "personal.attach", params: {
    format: 1, app: { harness: "opencode2", version: "2.7.0", channel: "latest" }, plugin: own.sent[0]!.params.plugin, folder: "/work/project",
    store: { database: join(own.home, "opencode", "opencode.db"), data: join(own.home, "opencode"), config: own.sent[0]!.params.store.config },
  } });
  const { system, messages } = await own.request();
  const step = own.sent.find(({ params }) => params?.path === "/own/step")!.params.body;
  assert.deepEqual([step.context, step.output], [200_000, 64_000]);
  assert.deepEqual(system.map(({ text }) => text), ["app", "Use search."]);
  assert.equal(messages.length, 1);
  await own.stop!();
});

test("without CortexKit OpenCode starts, and a request goes out as OpenCode built it", async () => {
  const own = await app({ away: () => true });
  assert.deepEqual([...own.offered], []);
  const { system, messages } = await own.request();
  const { hints } = await own.words();
  assert.deepEqual([system.length, messages.length, hints.length], [1, 1, 1]);
  assert.match(hints[0]!, /missing until you restart OpenCode/);
  await own.stop!();
  const refused = await app({ answer: () => { throw Object.assign(new Error("Switched off."), { code: "personal_chats_off" }); } });
  assert.deepEqual(await refused.words(), { hints: [] }, "switched off is the person's own choice");
  await refused.stop!();
});

test("the person hears which part of CortexKit is too old for this app", async () => {
  const own = await app({ answer: (method, params) => params?.path === "/own/tools" ? { tools: [], missing: [], too_old: ["aft", "magic-context"] } : serve(method, params) });
  assert.deepEqual((await own.words()).hints, ["Agent Foundational Toolkit and Context and Memory Manager are too old for your own OpenCode. Update CortexKit to use them here."]);
  await own.stop!();
});

test("the module hears whose call runs a subagent's chat", async () => {
  const own = await app({ answer: serve, sessions: { ses_child: { parentID: "ses_1" } } });
  for (const session of ["ses_1", "ses_child"]) await own.request(session);
  assert.deepEqual(own.sent.filter(({ method }) => method === "personal.open").map(({ params }) => params),
    [{ session_id: "ses_1", compacts: true, first: true }, { session_id: "ses_child", parent: "ses_1", compacts: true, first: true }]);
  await own.stop!();
});

test("the plugin names the version that it is released with", async () => {
  const cargo = await readFile(new URL("../../../crates/thalamus-harness-module/Cargo.toml", import.meta.url), "utf8");
  assert.equal(VERSION, /^version = "([^"]+)"/m.exec(cargo)![1]);
});

test("OpenCode asks about a command that nobody can read, although a general rule allows it", async () => {
  const tools = [{ ...TOOLS[0]!, name: "run", stands_in: "shell" }];
  const asks = (about?: string) => app({ sessions: { ses_1: { id: "ses_1", agent: "build", location: { directory: "/work/project" } } },
    answer: (method, params) => {
      const body = params?.body;
      if (params?.path === "/own/tools") return { tools };
      if (params?.path === "/own/tools/execute") return { accepted: true, pending: true, question: { id: "q1", permission: "bash", patterns: ["*"], always: [], ...(about ? { about } : {}) } };
      return body?.answer ? { accepted: true, result: { outcome: "completed", result: "ran" } } : { accepted: true, pending: true };
    } });
  for (const [about, effect] of [["unreadable_command", "ask"], [undefined, "allow"]] as const) {
    const own = await asks(about);
    await own.tools.get("shell")!.execute({}, { sessionID: "ses_1", messageID: "msg_1", id: "call_1", agent: "build" });
    assert.deepEqual(own.decided, [effect]);
    await own.stop!();
  }
  const without = await app({ answer: (method, params) => params?.path === "/own/tools" ? { tools } : serve(method, params), hooked: false });
  assert.deepEqual([...without.offered], [], "without the hook OpenCode keeps its own shell");
  await without.stop!();
});

test("a tool of one kind of chat is taken out of the other kind's requests", async () => {
  const tools = [...TOOLS, { ...TOOLS[0]!, name: "keep", only: "subagent" }, { ...TOOLS[0]!, name: "run", stands_in: "shell", only: "chat" }];
  const own = await app({ sessions: { ses_part: { parentID: "ses_1" } },
    answer: (method, params) => params?.path === "/own/tools" ? { tools } : serve(method, params) });
  const offered = async (session: string) => Object.keys((await own.request(session, { search: {}, keep: {}, shell: {}, theirs: {} })).tools);
  assert.deepEqual(await offered("ses_1"), ["search", "shell", "theirs"]);
  assert.deepEqual(await offered("ses_part"), ["search", "keep", "theirs"]);
});

test("while CortexKit isn't running, a chat works with OpenCode's own tools", async () => {
  const home = await mkdtemp(join(tmpdir(), "own-away-"));
  const kept = await keptTools(dataFolder({ XDG_DATA_HOME: home }), "opencode2", "/work/project");
  await kept.write([...TOOLS, { name: "bash", stands_in: "shell", input_schema: { type: "object", properties: {} } }]);
  let stopped = true;
  const own = await app({ away: () => stopped, answer: serve, env: { XDG_DATA_HOME: home }, apps: ["shell"] });
  const request = async (denied = false) => {
    const { tools, system } = await own.request("ses_1", { search: { of: "ours" }, ...(denied ? {} : { shell: { of: "ours" } }), opencode_shell: { of: "the app" }, theirs: { of: "another" } });
    return { tools, guided: system.length > 1 };
  };
  const apps = { tools: { shell: { of: "the app" }, theirs: { of: "another" } }, guided: false };
  const ours = { tools: { search: { of: "ours" }, shell: { of: "ours" }, theirs: { of: "another" } }, guided: true };
  assert.deepEqual(await request(), apps, "the app was started without CortexKit");
  assert.deepEqual((await request(true)).tools, { theirs: { of: "another" } }, "OpenCode took the tool out for this agent");
  // The link tries again a second after an attempt that failed.
  const again = () => new Promise((resolve) => setTimeout(resolve, 1_050));
  stopped = false;
  await again();
  assert.deepEqual(await request(), ours);
  stopped = true;
  // The service is away for a moment at each update, and other tools cost a new prompt cache.
  assert.deepEqual(await request(), ours);
  const call = own.tools.get("shell")!.execute({}, { sessionID: "ses_1", messageID: "msg_1", id: "call_1", agent: "build", signal: new AbortController().signal });
  await assert.rejects(call, /CortexKit isn't running/);
  assert.deepEqual(await request(), apps, "a call found no CortexKit");
  stopped = false;
  await again();
  assert.deepEqual(await request(), ours);
  await own.stop!();
});

test("in a process of a Fonso nothing is registered", async () => {
  for (const name of ["THALAMUS_BRIDGE_URL", "THALAMUS_HOLDER_ENDPOINT", "THALAMUS_MANAGED_HEAD", "THALAMUS_OPENCODE_VERSION", "CORTEXKIT_MANAGED_CHAT"]) {
    const own = await app({ env: { [name]: "1" }, answer: serve });
    assert.deepEqual([own.hooks.size, own.offered.size, own.sent.length, own.stop], [0, 0, 0, undefined], name);
  }
  assert.equal(managedProcess({ THALAMUS_OPENCODE2_BIN: "/bin/opencode" }, {}), false);
  assert.equal(managedProcess({}, { [Symbol.for("thalamus.opencode2.link")]: {} }), true);
});

test("beside a plugin that this one replaces it takes its tools back and leaves the chat alone", async () => {
  for (const plugin of [
    { source: { type: "package", target: "@cortexkit/opencode-magic-context@latest" }, state: { status: "active" } },
    { id: "aft-opencode", source: { type: "local" }, state: { status: "active" } },
  ]) {
    const own = await app({ plugins: [plugin], answer: serve });
    const { system } = await own.request();
    await own.request("ses_2");
    assert.deepEqual([system.length, own.offered.size, paths(own.sent).includes("/own/step")], [1, 0, false]);
    assert.match((await own.words()).off!, /^An old CortexKit plugin \(@cortexkit\/\S+\) still runs, so the new one does nothing in this folder\./);
    await own.stop!();
  }
  const failed = await app({ plugins: [{ id: "aft-opencode", source: { type: "local" }, state: { status: "failed" } }], answer: serve });
  await failed.request();
  assert.deepEqual([failed.offered.size, await failed.words()], [1, { hints: [] }]);
  await failed.stop!();
});

test("an old plugin that leaves its work to this one doesn't count, in its folder and as the only one", async () => {
  const marks = globalThis as Record<symbol, Set<string> | undefined>;
  const aside = Symbol.for("cortexkit.steps-aside/v1");
  const active = { state: { status: "active" } } as const;
  const byName = { source: { type: "package", target: "@cortexkit/aft-opencode@0.82.0" }, ...active } as const;
  const byPath = { id: "aft-opencode", source: { type: "local" }, ...active } as const;
  const works = async (plugins: Listed[]) => {
    const own = await app({ plugins, answer: serve });
    await own.request();
    const worked = paths(own.sent).includes("/own/step");
    assert.equal((await own.words()).off === undefined, worked);
    await own.stop!();
    return worked;
  };
  try {
    marks[aside] = new Set(["@cortexkit/aft-opencode\n/work/project"]);
    assert.ok(await works([byName]));
    assert.ok(await works([byPath]));
    assert.ok(!await works([byName, byPath]), "one of the two still works");
    assert.ok(!await works([byName, { id: "opencode-magic-context", source: { type: "local" }, ...active }]));
    marks[aside] = new Set(["@cortexkit/aft-opencode\n/work/another", "@cortexkit/aft-opencode"]);
    assert.ok(!await works([byName]), "it stepped aside in another folder");
  } finally { delete marks[aside]; }
});

test("the settings file that still names an old plugin is named", async () => {
  const home = await mkdtemp(join(tmpdir(), "own-beside-"));
  const folder = join(home, "project");
  await mkdir(folder);
  const store = storeOf("latest", { XDG_CONFIG_HOME: join(home, "config") }, home)!;
  const list = async () => ({ data: [{ source: { type: "package", target: "@cortexkit/opencode-magic-context@latest" }, state: { status: "active" } }] });
  const beside = () => besideOld(fake<Parameters<typeof besideOld>[0]>({ plugin: { list } }), folder, store, {});
  assert.deepEqual(await beside(), { plugin: "@cortexkit/opencode-magic-context" });
  const file = join(folder, "opencode.jsonc");
  await writeFile(file, '{ "plugins": ["@cortexkit/opencode-magic-context@latest"] }');
  assert.deepEqual(await beside(), { plugin: "@cortexkit/opencode-magic-context", file });
  assert.match(standsAside((await beside())!), /is still listed in .*opencode\.jsonc, so the new one does nothing/);
});

test("the module hears of a deletion and an undo, and a chat it calls changed asks again", async () => {
  const own = await app({ answer: serve });
  await own.request();
  const asked = () => paths(own.sent).filter((path) => path === "/own/step").length;
  assert.equal(asked(), 1);
  assert.deepEqual(await own.ask("chat_changed", { session_id: "ses_1" }), {});
  await own.request();
  assert.equal(asked(), 2);
  await assert.rejects(own.ask("chat_painted", {}));
  // A chat that made no request here isn't known to the module.
  own.publish({ type: "session.execution.succeeded", data: { sessionID: "ses_other" } });
  own.publish({ type: "session.execution.succeeded", data: { sessionID: "ses_1" } });
  own.publish({ type: "session.revert.committed", data: { sessionID: "ses_1", to: "msg_1" } });
  own.publish({ type: "session.deleted", data: { sessionID: "ses_1" } });
  while (own.sent.filter(({ method }) => method === "personal.changed").length < 3) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(own.sent.filter(({ method }) => method === "personal.changed").map(({ params }) => params),
    [{ session_id: "ses_1", turn_ended: true }, { session_id: "ses_1", undone_to: "msg_1" }, { session_id: "ses_1", deleted: true }]);
  await own.stop!();
});

test("the module hears when the person writes into the running turn of a chat that it knows", async () => {
  const own = await app({ answer: serve });
  const write = (sessionID: string, delivery: string) => own.hooks.get("prompt")!({ sessionID, messageID: "msg_9", prompt: { text: "Stop waiting." }, delivery });
  await write("ses_1", "steer");
  await own.request();
  await write("ses_1", "queue");
  await write("ses_1", "steer");
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(own.sent.filter(({ method }) => method === "personal.changed").map(({ params }) => params), [{ session_id: "ses_1", person_wrote: true }]);
  await own.stop!();
});

test("the module gets the models and a task's answer, and hears nothing of the task's own session", async () => {
  const own = await app({ answer: serve });
  const { models: [first], sign_ins: [signIn] } = await own.ask("models", {}) as { models: [{ provider: string; model: string }]; sign_ins: [{ names: string; name: string }] };
  const entry = { provider: first.provider, model: first.model, sign_in: { names: signIn.names, name: signIn.name } };
  const task = { task_id: "t1", conversation: "c1", entry, system: "You write summaries.", messages: [{ role: "user", text: "Sum this up." }], max_output_tokens: 100, ms: 1_000 };
  assert.deepEqual(await own.ask("task", task), { state: "done", text: "A summary.", cut: false, usage: { input: 1, output: 1, cache_read: 0, cache_write: 0 } });
  assert.deepEqual(await own.ask("task_ended", { conversation: "c1" }), {});
  await own.request();
  for (const sessionID of ["ses_task", "ses_1"]) own.publish({ type: "session.deleted", data: { sessionID } });
  while (!own.sent.some(({ method }) => method === "personal.changed")) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(own.sent.filter(({ params }) => params?.deleted).map(({ params }) => params.session_id), ["ses_1"]);
  await own.stop!();
});

test("the plugin finds OpenCode's store by OpenCode's own rule", () => {
  const of = (channel: string, env: NodeJS.ProcessEnv) => storeOf(channel, env, "/home/ada");
  assert.deepEqual(of("latest", {}), { database: resolve("/home/ada/.local/share/opencode/opencode.db"), data: normalize("/home/ada/.local/share/opencode"), config: normalize("/home/ada/.config/opencode") });
  assert.equal(of("my/branch", {})!.database, resolve("/home/ada/.local/share/opencode/opencode-my-branch.db"));
  assert.equal(of("my/branch", { OPENCODE_DISABLE_CHANNEL_DB: "1" })!.database, resolve("/home/ada/.local/share/opencode/opencode.db"));
  assert.deepEqual(of("latest", { OPENCODE_DB: "/data/chats.db", XDG_DATA_HOME: "/share", OPENCODE_CONFIG_DIR: "/conf" }), { database: resolve("/data/chats.db"), data: normalize("/share/opencode"), config: "/conf" });
  assert.equal(of("latest", { OPENCODE_DB: "work.db" })!.database, resolve("/home/ada/.local/share/opencode/work.db"));
  assert.equal(of("latest", { OPENCODE_DB: ":memory:" }), undefined);
});

test("the plugin's files lie in CortexKit's data folder, by the place they belong to", async () => {
  assert.equal(dataFolder({}, "linux", "/home/ada"), normalize("/home/ada/.local/share/cortexkit/thalamus-harness/personal"));
  assert.equal(dataFolder({ XDG_DATA_HOME: "/share", LOCALAPPDATA: "/local" }, "win32", "/home/ada"), normalize("/share/cortexkit/thalamus-harness/personal"));
  assert.equal(dataFolder({ LOCALAPPDATA: "/local" }, "win32", "/home/ada"), normalize("/local/cortexkit/thalamus-harness/personal"));
  assert.equal(dataFolder({ LOCALAPPDATA: "/local" }, "darwin", "/home/ada"), normalize("/home/ada/.local/share/cortexkit/thalamus-harness/personal"));
  const home = await realpath(await mkdtemp(join(tmpdir(), "own-place-")));
  const alias = `${home}-alias`;
  await symlink(home, alias);
  const views = (store: string, harness: "opencode2" | "pi" = "opencode2") => viewsFolder("/data", harness, store);
  assert.equal(await views(join(alias, "new", "opencode.db")), await views(join(home, "new", "opencode.db")));
  assert.notEqual(await views(join(home, "a.db")), await views(join(home, "b.db")));
  assert.notEqual(await views(home), await views(home, "pi"));

  const kept = await keptTools(home, "opencode2", "/work/project");
  assert.equal(await kept.read(), undefined);
  await kept.write([{ ...TOOLS[0]!, stands_in: "grep" }]);
  assert.deepEqual(await kept.read(), [{ ...TOOLS[0], stands_in: "grep" }]);
  assert.equal(await (await keptTools(home, "opencode2", "/work/other")).read(), undefined);
  const [file] = await readdir(join(home, "tools"));
  // Windows has no such modes: there the folder inherits the rights of the person's own folder.
  if (process.platform !== "win32") assert.deepEqual([(await stat(join(home, "tools"))).mode & 0o777, (await stat(join(home, "tools", file!))).mode & 0o777], [0o700, 0o600]);
});

test("one settings file that switches OpenCode's own compaction off counts", async () => {
  const home = await mkdtemp(join(tmpdir(), "own-settings-"));
  const folder = join(home, "work", "project");
  await mkdir(join(home, "work", ".opencode"), { recursive: true });
  await mkdir(folder);
  const store = storeOf("latest", { XDG_CONFIG_HOME: join(home, "config") }, home)!;
  const managed = join(home, "managed");
  const compacts = (env: NodeJS.ProcessEnv = {}) => compactsByItself(folder, store, env, managed);
  await writeFile(join(folder, "opencode.json"), JSON.stringify({ share: { auto: false }, compaction: { auto: true } }));
  assert.equal(await compacts(), true);
  assert.equal(await compacts({ OPENCODE_CONFIG_CONTENT: '{"compaction":{"auto":false}}' }), false);
  // Words in a comment are no setting, and slashes in a text start no comment.
  await writeFile(join(home, "work", ".opencode", "opencode.jsonc"), '{\n  // "compaction": { "auto": false }\n  "theme": "https://example.com", /* "compaction": { "auto": false } */\n}');
  assert.equal(await compacts(), true);
  // Each place that OpenCode reads: a folder above, the file named by the environment, the
  // person's own folder for one project, and an administrator's folder.
  const off = '{\n  // Never by itself.\n  "compaction": {\n    "auto": /* off */ false,\n  },\n}';
  for (const [file, env] of [
    [join(home, "work", ".opencode", "opencode.jsonc"), {}],
    [join(home, "named.json"), { OPENCODE_CONFIG: join(home, "named.json") }],
    [join(home, "config", "opencode", "project", "p1", "opencode.json"), {}],
    [join(managed, "opencode.json"), {}],
  ] as const) {
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, off);
    assert.equal(await compacts(env), false, file);
    await rm(file);
    assert.equal(await compacts(env), true, file);
  }
});

test("the log says when and why CortexKit was away, once a minute, and never quotes a chat", async () => {
  const home = await mkdtemp(join(tmpdir(), "own-log-"));
  const path = join(home, "logs", "opencode2.log");
  let at = Date.parse("2026-12-29T21:00:00Z");
  const log = createLog(home, "opencode2", () => at);
  const lines = async (file = path) => { await log.written(); return (await readFile(file, "utf8")).trimEnd().split("\n"); };
  const away = Object.assign(new Error("CortexKit didn't answer\nin time"), { code: "cortexkit_away" });
  log("a request went on without CortexKit", away);
  log("a request went on without CortexKit", away);
  assert.deepEqual(await lines(), ["2026-12-29T21:00:00.000Z a request went on without CortexKit: cortexkit_away: CortexKit didn't answer in time"]);
  at += 60_000;
  log("a request went on without CortexKit", away);
  let broken: unknown;
  try { JSON.parse("the person's words"); } catch (error) { broken = error; }
  log("a request went on without CortexKit", broken);
  assert.deepEqual((await lines()).slice(1), [
    "2026-12-29T21:01:00.000Z a request went on without CortexKit: cortexkit_away: CortexKit didn't answer in time",
    "2026-12-29T21:01:00.000Z a request went on without CortexKit: SyntaxError",
  ]);
  if (process.platform !== "win32") assert.equal((await stat(path)).mode & 0o777, 0o600);
  // A full file makes room, and the one before it stays readable.
  await writeFile(path, "x".repeat(257 * 1024));
  log("the last one");
  assert.deepEqual(await lines(), ["2026-12-29T21:01:00.000Z the last one"]);
  assert.equal((await stat(`${path}.1`)).size, 257 * 1024);
  // A place that can't be written ends nothing.
  await writeFile(join(home, "file"), "");
  const nowhere = createLog(join(home, "file"), "pi");
  nowhere("no room");
  await nowhere.written();
});
