// Keeping a running Pi's model list fresh (head/models.ts), against a stand-in for Pi's model
// registry whose online list a test changes and whose refreshes a test can hold.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { test } from "node:test";
import type { TestContext } from "node:test";
import thalamus from "../index.ts";
import catalog from "../catalog.ts";
import { keepModelsFresh, MODEL_LISTS, MODELS_CHANGED, MODELS_PENDING, MODELS_READY } from "../head/models.ts";
import type { FreshOptions, ModelRegistry } from "../head/models.ts";
import type { HeadConnection } from "../head/connect.ts";
import { fakePi, FakeSessionManager } from "./fake-pi.ts";
import { fake } from "./fakes.ts";

type Asked = { allowNetwork?: boolean; providers?: readonly string[]; signal?: AbortSignal };
const EVERY_MS = 20;
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until(check: () => unknown, what: string) {
  for (let i = 0; i < 2_000; i++) {
    if (check()) return;
    await pause(5);
  }
  assert.fail(`timed out waiting for ${what}`);
}

// `test` has a list on pi.dev, which Pi limits; `openrouter` is asked every time. A refresh
// over the network replaces what Pi offers with `online`.
function rig() {
  const asked: Asked[] = [];
  const notices: string[] = [];
  const state = {
    offers: ["test/old"], online: ["test/old"],
    // What a refresh over the network does beside that: wait, throw or name a failed provider.
    hold: undefined as Promise<unknown> | undefined, fails: undefined as "throws" | "errors" | undefined,
    running: 0, atOnce: 0,
    registered: [] as object[],
  };
  const registry = fake<ModelRegistry>({
    getAvailable: () => state.offers.map((name) => ({ provider: name.split("/")[0], id: name.split("/")[1] })),
    getProvider: (id: string) => ({ id, refreshModelsAuth: id === "openrouter" ? undefined : "configured" }),
    getRegisteredProviderIds: () => state.registered.map((_, index) => String(index)),
    getRegisteredNativeProvider: () => undefined,
    getRegisteredProviderConfig: (id: string) => state.registered[Number(id)],
    async refresh(options: Asked) {
      if (!options.allowNetwork) return { aborted: false, errors: new Map() };
      asked.push(options);
      state.running++;
      state.atOnce = Math.max(state.atOnce, state.running);
      try {
        const ended = new Promise((resolve) => options.signal!.addEventListener("abort", resolve, { once: true }));
        await Promise.race([state.hold, ended]);
        if (options.signal!.aborted) return { aborted: true, errors: new Map() };
        if (state.fails === "throws") throw new TypeError("fetch failed: https://pi.dev/secret");
        if (state.fails) return { aborted: false, errors: new Map([["test", new Error("500")]]) };
        state.offers = [...state.online];
        return { aborted: false, errors: new Map() };
      } finally {
        state.running--;
      }
    },
  });
  const ui = { notify: (text: string, kind?: string) => { notices.push(`${kind}: ${text}`); } };
  const own = ui.notify;
  return { asked, notices, state, registry, ui, own, changes: () => notices.filter((text) => text === `info: ${MODELS_CHANGED}`).length };
}

function keep(t: TestContext, r: ReturnType<typeof rig>, options: Partial<FreshOptions> = {}) {
  const stop = keepModelsFresh(fake({ ui: r.ui, modelRegistry: r.registry }), {
    env: { [MODEL_LISTS]: "online" }, attached: Promise.resolve(true), everyMs: EVERY_MS, settleMs: 0, ...options,
  });
  t.after(stop);
  return stop;
}

test("a new model is noticed once, and an unchanged list not at all", async (t) => {
  const r = rig();
  keep(t, r);
  await until(() => r.asked.length > 2, "repeated refreshes");
  assert.deepEqual(r.notices, []);
  r.state.online = ["test/old", "test/new"];
  await until(() => r.changes(), "the notice");
  const seen = r.asked.length;
  await until(() => r.asked.length > seen + 2, "refreshes after the notice");
  assert.deepEqual(r.notices, [`info: ${MODELS_CHANGED}`]);
  assert.ok(r.asked.every((options) => !("force" in options)));
});

test("a model that Pi's own look at its start found is noticed too", async (t) => {
  const r = rig();
  let attach = (_: boolean) => {};
  keep(t, r, { attached: new Promise((resolve) => { attach = resolve; }) });
  // Pi's own refresh ends between the session's start and the attach.
  r.state.offers = r.state.online = ["test/old", "test/new"];
  attach(true);
  await until(() => r.changes(), "the notice");
});

test("no refresh starts while another runs", async (t) => {
  const r = rig();
  let release = () => {};
  r.state.hold = new Promise<void>((resolve) => { release = resolve; });
  keep(t, r);
  await until(() => r.asked.length, "the first refresh");
  await pause(EVERY_MS * 5);
  assert.equal(r.asked.length, 1);
  release();
  await until(() => r.asked.length > 2, "the next ones");
  assert.equal(r.state.atOnce, 1);
});

test("a refresh without an answer is given up, and the next one is made", async (t) => {
  const r = rig();
  r.state.hold = new Promise(() => {});
  keep(t, r, { giveUpMs: 30 });
  await until(() => r.asked.length > 1, "a second refresh");
  assert.ok(r.asked[0]!.signal!.aborted);
  assert.match(r.notices[0]!, /^info: Pi could not refresh its model list .*no answer in time/);
  assert.equal(r.notices.length, 1);
});

test("the session's end stops a running refresh and every later one", async (t) => {
  const r = rig();
  const stop = keep(t, r);
  await until(() => r.asked.length > 1, "a repeat");
  r.state.hold = new Promise(() => {});
  await until(() => r.state.running, "a refresh that waits");
  stop();
  await until(() => !r.state.running, "that refresh's end");
  const asked = r.asked.length;
  await pause(EVERY_MS * 5);
  assert.equal(r.asked.length, asked);
  assert.deepEqual(r.notices, [], "an end is no failure");
  assert.equal(r.ui.notify, r.own);
});

// An updated extension starts its own before the old one ends, on the same Pi.
test("a second start on the same Pi leaves no trace of the first", async (t) => {
  const r = rig();
  const first = keep(t, r);
  const wrapped = r.ui.notify;
  const second = keep(t, r);
  assert.equal(r.ui.notify, wrapped, "each update wraps Pi's notices once more");
  first();
  r.ui.notify("hello", "info");
  assert.deepEqual(r.notices, ["info: hello"]);
  second();
  assert.equal(r.ui.notify, r.own);
});

test("the pause between two refreshes doesn't keep the process running", () => {
  const models = new URL("../head/models.ts", import.meta.url).href;
  const script = `import { keepModelsFresh } from ${JSON.stringify(models)};
    const registry = { getAvailable: () => [], getProvider: () => undefined, getRegisteredProviderIds: () => [],
      refresh: async ({ allowNetwork }) => { if (allowNetwork) console.log("asked"); return { aborted: false, errors: new Map() }; } };
    const ui = { notify() {} };
    keepModelsFresh({ ui, modelRegistry: registry }, { env: { THALAMUS_MODEL_LISTS: "online" }, attached: Promise.resolve(true) });
    ui.notify(${JSON.stringify(MODELS_READY)}, "info");`;
  const out = execFileSync(process.execPath, ["--input-type=module", "-e", script], { timeout: 20_000, encoding: "utf8" });
  assert.equal(out, "asked\n");
});

for (const fails of ["throws", "errors"] as const) {
  test(`failed refreshes are said once until one succeeds (${fails})`, async (t) => {
    const r = rig();
    r.state.fails = fails;
    keep(t, r);
    await until(() => r.asked.length > 3, "several failures");
    assert.equal(r.notices.length, 1);
    assert.match(r.notices[0]!, /^info: Pi could not refresh its model list from pi\.dev/);
    assert.doesNotMatch(r.notices[0]!, /secret/);
    r.state.fails = undefined;
    const failed = r.asked.length;
    await until(() => r.asked.length > failed + 2, "successes");
    r.state.fails = fails;
    await until(() => r.notices.length === 2, "the second failure's line");
  });
}

test("while the key plugin's models are to come, nothing is asked and nothing said", async (t) => {
  const r = rig();
  r.state.online = ["test/old", "test/new", "plugin/one"];
  keep(t, r);
  r.ui.notify(MODELS_PENDING, "info");
  await pause(EVERY_MS * 5);
  assert.equal(r.asked.length, 0);
  assert.deepEqual(r.notices, [`info: ${MODELS_PENDING}`], "the plugin's notice still reaches the module");
  r.state.offers = ["test/old", "plugin/one"];
  r.ui.notify(MODELS_READY, "info");
  await until(() => r.changes(), "the change after Ready");
  assert.deepEqual(r.notices, [MODELS_PENDING, MODELS_READY, MODELS_CHANGED].map((text) => `info: ${text}`));
});

test("without the key plugin's word, the first refresh waits a while for registrations", async (t) => {
  const r = rig();
  keep(t, r, { settleMs: EVERY_MS * 5 });
  await pause(EVERY_MS * 2);
  assert.equal(r.asked.length, 0);
  await until(() => r.asked.length, "the first refresh");

  const told = rig();
  keep(t, told, { settleMs: 60_000 });
  told.ui.notify(MODELS_READY, "info");
  await until(() => told.asked.length, "a refresh as soon as Ready is said");
});

test("a refresh that a registration ended is made again at once", async (t) => {
  const r = rig();
  let release = () => {};
  r.state.hold = new Promise<void>((resolve) => { release = resolve; });
  r.state.registered = [{}];
  keep(t, r, { everyMs: 60_000 });
  await until(() => r.asked.length, "the first refresh");
  // The same provider again: Pi keeps a new object under the same name.
  r.state.registered = [{}];
  release();
  await until(() => r.asked.length === 2, "the second one");
  await pause(EVERY_MS * 3);
  assert.equal(r.asked.length, 2, "nothing was registered during the second one");
});

test("a change that the key plugin announced isn't announced again", async (t) => {
  const r = rig();
  keep(t, r);
  await until(() => r.asked.length > 1, "a repeat");
  r.state.offers = r.state.online = ["test/old", "plugin/one"];
  r.ui.notify(MODELS_READY, "info");
  const asked = r.asked.length;
  await until(() => r.asked.length > asked + 2, "later refreshes");
  assert.equal(r.changes(), 0);
});

test("nothing is asked unless the module lets this Pi, nor by a Pi that isn't attached", async (t) => {
  for (const options of [{ env: {} }, { attached: Promise.resolve(false) }]) {
    const r = rig();
    keep(t, r, options);
    await pause(EVERY_MS * 3);
    assert.equal(r.asked.length, 0);
  }
});

test("a provider whose requests Pi doesn't limit is asked only every four hours", async (t) => {
  const r = rig();
  r.state.offers = r.state.online = ["test/old", "openrouter/one"];
  keep(t, r, { limitMs: EVERY_MS * 4 });
  await until(() => r.asked.some((options) => !options.providers), "a refresh of every provider");
  assert.ok(r.asked.length > 2, "every provider was asked too early");
  assert.ok(r.asked.slice(0, -1).every((options) => options.providers!.join() === "test"));
});

test("a session start returns while Pi's refresh waits, and its shutdown ends the refresh", async () => {
  const r = rig();
  r.state.hold = new Promise(() => {});
  const pi = fakePi();
  const manager = new FakeSessionManager();
  manager.getSessionFile = () => "/project/session.jsonl";
  let opened = false;
  Object.assign(pi, { getSettings: () => ({ compaction: { enabled: false }, cacheWarming: "off" }),
    getAllTools: () => [], getCommands: () => [], getActiveTools: () => [], registerTool() {}, setActiveTools() {} });
  thalamus(pi, { env: { [MODEL_LISTS]: "online" }, compose: { loadHelpers: async () => fake({}) }, headOptions: {
    launch: "ab".repeat(32), holder: { link: { origin: "http://127.0.0.1:1", token: "ab".repeat(32) } }, readVersion: async () => "1.11.0",
    connect: () => fake<HeadConnection>({
      open: async () => { opened = true; return { lineage: "line", first_ordinal: 0, seq: 0, run_control: "rpc" }; },
      watch: () => new Promise(() => {}), close() {}, setToolOrder() {},
    }),
  } });
  const ctx = { sessionManager: manager, cwd: "/project", ui: r.ui, modelRegistry: r.registry, shutdown() {} };
  await pi.emit("session_start", {}, ctx);
  assert.equal(r.asked.length, 0, "the refresh waits for the attach");
  await until(() => r.state.running, "the refresh");
  assert.ok(opened);
  await pi.emit("session_shutdown", {}, ctx);
  await until(() => !r.state.running, "the refresh's end");
});

test("a Pi started only for its list looks for new models before its start is over", async (t) => {
  const env = process.env;
  t.after(() => { process.env = env; });
  process.env = { [MODEL_LISTS]: "online" };
  const r = rig();
  r.state.online = ["test/old", "test/new"];
  const start = async () => {
    const pi = fakePi();
    catalog(pi);
    await pi.emit("session_start", {}, { modelRegistry: r.registry });
  };
  await start();
  assert.deepEqual(r.state.offers, ["test/old", "test/new"]);
  assert.ok(r.asked.every((options) => options.signal && !options.providers));

  // A failure ends the look at once, and the start goes on with the models there are.
  r.asked.length = 0;
  r.state.fails = "throws";
  await start();
  assert.equal(r.asked.length, 1);

  process.env = {};
  await start();
  assert.equal(r.asked.length, 1);
});
