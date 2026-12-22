// The loader that switches between versions of the plugin (loader/index.ts): it routes
// every hook to the version in use, switches only after the new one took over the
// folder's running sessions, and never loads a broken version, nor tries one twice.
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { complete, instance, LOADER_API } from "../index.ts";
import { createLoader, LOADER_ID, setupLoader } from "../loader/index.ts";
import type { LoaderOptions, Version, VersionHost } from "../loader/index.ts";
import { fake } from "./fakes.ts";

type Hook = (event: unknown) => unknown;

// A plugin context that records the hooks registered on it.
function context() {
  const hooks = new Map<string, Hook>();
  const add = (name: string) => (kind: string, fn: Hook) => { hooks.set(`${name}.${kind}`, fn); return Promise.resolve({}); };
  const ctx = {
    location: { directory: "/work/folder" },
    session: { hook: add("session") },
    tool: { hook: add("tool") },
    permission: { hook: add("permission") },
  };
  return { ctx: fake<Parameters<typeof createLoader>[0]>(ctx), hooks };
}

// A version that records what reached it.
function version(name: string, seen: string[]) {
  return {
    LOADER_API: 1,
    complete: name,
    instance(_ctx: unknown, host: VersionHost): Version {
      seen.push(`${name}:instance`);
      return {
        async context() { seen.push(`${name}:context`); host.observe({}); },
        async prompt() { seen.push(`${name}:prompt`); },
        async compaction() { seen.push(`${name}:compaction`); },
        gate() { seen.push(`${name}:gate`); },
        async hydrate(sessions) { seen.push(`${name}:hydrate:${sessions.map((s) => s.session_id).join(",")}`); },
        async retire() { seen.push(`${name}:retire`); },
      };
    },
  };
}

// The module's registrations route, naming `wanted.version` at `wanted.entry`.
function module(wanted: { version: string; entry: string } | (() => { version: string; entry: string }), calls: { headers: Record<string, string>; body: unknown }[] = []) {
  const fetchImpl = (async (_url: string, init: RequestInit) => {
    calls.push({ headers: init.headers as Record<string, string>, body: JSON.parse(String(init.body)) });
    const plugin = typeof wanted === "function" ? wanted() : wanted;
    return new Response(JSON.stringify({ plugin, sessions: [{ session_id: "ses_a", tools: [], allowed: [] }] }));
  }) as typeof fetch;
  return { fetchImpl, calls };
}

// The module link, set up as if a version had already read it, so the tests need no
// inherited token descriptor.
const LINK = Symbol.for("thalamus.opencode2.link");
(globalThis as { [LINK]?: unknown })[LINK] = Object.freeze({ url: "http://127.0.0.1:1", token: "0".repeat(64) });

function options(load: LoaderOptions["load"], fetchImpl: typeof fetch, errors: string[] = []): LoaderOptions {
  return { load, fetchImpl, onError: (message) => errors.push(message) };
}

test("setup registers every hook, then the first version takes over the folder's sessions", async () => {
  const seen: string[] = [];
  const { ctx, hooks } = context();
  const { fetchImpl, calls } = module({ version: "va", entry: "/v/a" });
  const { loader, hooks: registered } = setupLoader(ctx, options(async () => version("a", seen), fetchImpl));
  await Promise.all(registered);
  assert.deepEqual([...hooks.keys()].sort(), [
    "permission.evaluate", "session.compaction", "session.context", "session.experimental.ws.handshake", "session.experimental.ws.send", "session.generate", "session.http.request", "session.prompt", "session.retry", "session.title", "tool.execute.before",
  ]);
  await loader.start();
  assert.deepEqual(seen, ["a:instance", "a:hydrate:ses_a"]);
  assert.equal(calls[0]!.body && (calls[0]!.body as { location: string }).location, "/work/folder");
  assert.equal(calls[0]!.headers["x-thalamus-loader"], LOADER_ID);
  // Thalamus's module learns the loaded version before setup returns: it hands this
  // folder no prompt until then, and no hook runs before a prompt.
  assert.equal(calls.length, 2);
  assert.equal(calls[0]!.headers["x-thalamus-plugin"], "none");
  assert.equal(calls[1]!.headers["x-thalamus-plugin"], "va");
  await hooks.get("session.context")!({});
  await hooks.get("tool.execute.before")!({});
  assert.deepEqual(seen.slice(2), ["a:context", "a:gate"]);
});

test("a first version that fails to load is reported before setup returns", async () => {
  const { ctx } = context();
  const errors: string[] = [];
  const { fetchImpl, calls } = module({ version: "vbroken", entry: "/v/broken-first" });
  const loader = createLoader(ctx, options(async () => { throw new Error("boom"); }, fetchImpl, errors));
  await loader.start();
  assert.equal(loader.version(), undefined);
  assert.equal(calls.length, 2);
  assert.equal(calls[1]!.headers["x-thalamus-plugin"], "none");
  assert.equal(calls[1]!.headers["x-thalamus-plugin-failed"], "vbroken");
});

test("an answer naming a new version moves the next hook call to it and retires the old one", async () => {
  const seen: string[] = [];
  const { ctx } = context();
  const hostRef: { host?: VersionHost } = {};
  const versions = {
    "/v/a": { ...version("a", seen), instance(c: unknown, host: VersionHost) { hostRef.host = host; return version("a", seen).instance(c, host); } },
    "/v/b": version("b", seen),
  } as Record<string, ReturnType<typeof version>>;
  let named = { version: "va", entry: "/v/a" };
  const { fetchImpl } = module(() => named);
  const loader = createLoader(ctx, options(async (entry) => versions[entry]!, fetchImpl));
  await loader.start();
  assert.equal(hostRef.host!.headers()["x-thalamus-plugin"], "va");
  // A tool answer to version a names b.
  named = { version: "vb", entry: "/v/b" };
  hostRef.host!.observe({ plugin: named });
  await (await loader.using()).prompt(fake({}));
  assert.equal(loader.version(), "vb");
  assert.deepEqual(seen, ["a:instance", "a:hydrate:ses_a", "b:instance", "b:hydrate:ses_a", "a:retire", "b:prompt"]);
});

test("the loaded version fixes argument errors and retires its after hook on a hot switch", async () => {
  const { ctx } = context();
  const after = new Set<Hook>();
  Object.assign(ctx.tool, {
    async hook(name: string, callback: Hook) {
      assert.equal(name, "execute.after");
      after.add(callback);
      return { dispose: async () => { after.delete(callback); } };
    },
    async transform() { return { dispose: async () => {} }; },
    async reload() {},
  });
  let hostOfFirst: VersionHost | undefined;
  let named = { version: "va", entry: "/v/a" };
  const load = async (entry: string) => ({
    LOADER_API, complete,
    instance(context: Parameters<typeof instance>[0], host: VersionHost) {
      if (entry === "/v/a") hostOfFirst = host;
      return instance(context, host);
    },
  });
  const fetchImpl = fake<typeof fetch>(async () => new Response(JSON.stringify({
    plugin: named, sessions: [{ session_id: "ses_a", tools: [{ name: "ctx_note" }], allowed: ["ctx_note"] }],
  })));
  const loader = createLoader(ctx, options(load, fetchImpl));
  const checkActiveHook = async () => {
    assert.equal(after.size, 1);
    const [active] = after;
    const error = new Error('Invalid arguments for tool "thalamus_ctx_note":\n- content: Missing key');
    await active!({ sessionID: "ses_a", tool: "thalamus_ctx_note", status: "error", error });
    assert.equal(error.message, 'Invalid arguments for tool "ctx_note":\n- content: Missing key');
    return active;
  };
  await loader.start();
  const retired = await checkActiveHook();
  named = { version: "vb", entry: "/v/b" };
  hostOfFirst!.observe({ plugin: named });
  await loader.using();
  assert.equal(loader.version(), "vb");
  assert.notEqual(await checkActiveHook(), retired);
});

test("a switch hands the fork questions the old version answers to the new one before it answers", async () => {
  const seen: string[] = [];
  const { ctx } = context();
  const hostRef: { host?: VersionHost } = {};
  const adopted: unknown[] = [];
  const withForks = (name: string, extra: Partial<Version>) => ({
    ...version(name, seen),
    instance(c: unknown, host: VersionHost) { hostRef.host = host; return { ...version(name, seen).instance(c, host), ...extra }; },
  });
  const versions = {
    "/v/a": withForks("a", { forks: () => [["ses_fork", { run_id: "fork-run-1", question: "msg_q" }]] }),
    "/v/b": withForks("b", { adoptForks: (forks: unknown) => { adopted.push(forks); } }),
  } as Record<string, ReturnType<typeof version>>;
  let named = { version: "va", entry: "/v/a" };
  const { fetchImpl } = module(() => named);
  const loader = createLoader(ctx, options(async (entry) => versions[entry]!, fetchImpl));
  await loader.start();
  named = { version: "vb", entry: "/v/b" };
  hostRef.host!.observe({ plugin: named });
  await (await loader.using()).prompt(fake({}));
  assert.equal(loader.version(), "vb");
  assert.deepEqual(adopted, [[["ses_fork", { run_id: "fork-run-1", question: "msg_q" }]]]);
});

for (const [name, broken] of [
  ["throws while it loads", async () => { throw new Error("top-level throw"); }],
  ["did not finish evaluating", async () => ({ LOADER_API: 1, instance: () => ({}) })],
  ["speaks another loader interface", async () => ({ ...version("x", []), LOADER_API: 2 })],
] as const) {
  test(`a version that ${name} keeps the old one, is reported once, and is never tried again`, async () => {
    const bad = `/v/bad-${name.split(" ")[0]}`;
    const seen: string[] = [];
    const { ctx } = context();
    const hostRef: { host?: VersionHost } = {};
    let loadsOfBad = 0;
    const load = async (entry: string) => {
      if (entry === "/v/a") {
        const a = version("a", seen);
        return { ...a, instance(c: unknown, host: VersionHost) { hostRef.host = host; return a.instance(c, host); } };
      }
      loadsOfBad += 1;
      return broken();
    };
    const errors: string[] = [];
    const { fetchImpl } = module({ version: "va", entry: "/v/a" });
    const loader = createLoader(ctx, options(load as LoaderOptions["load"], fetchImpl, errors));
    await loader.start();
    hostRef.host!.observe({ plugin: { version: "vbad", entry: bad } });
    await (await loader.using()).context(fake({}));
    assert.equal(loader.version(), "va");
    assert.equal(errors.length, 1, errors.join("\n"));
    // The next request says so, and once it was answered it no longer does.
    assert.equal(hostRef.host!.headers()["x-thalamus-plugin-failed"], "vbad");
    hostRef.host!.observe({});
    assert.equal(hostRef.host!.headers()["x-thalamus-plugin-failed"], undefined);
    // Named again, it is not loaded again.
    hostRef.host!.observe({ plugin: { version: "vbad", entry: bad } });
    await (await loader.using()).context(fake({}));
    assert.equal(loadsOfBad, 1);
    assert.equal(loader.version(), "va");
  });
}

test("a module that doesn't answer leaves the hooks refusing, and the next call tries again", async () => {
  const seen: string[] = [];
  const { ctx } = context();
  let up = false;
  const fetchImpl = (async () => {
    if (!up) throw new Error("connection refused");
    return new Response(JSON.stringify({ plugin: { version: "va", entry: "/v/a" }, sessions: [] }));
  }) as typeof fetch;
  const loader = createLoader(ctx, options(async () => version("a", seen), fetchImpl));
  await loader.start();
  await assert.rejects(loader.using(), { code: "thalamus_unavailable" });
  up = true;
  await (await loader.using()).compaction(fake({}));
  assert.deepEqual(seen, ["a:instance", "a:hydrate:", "a:compaction"]);
});

test("a version that can't take over the sessions yet is tried again, not refused", async () => {
  const seen: string[] = [];
  const { ctx } = context();
  let ready = false;
  const load = async () => {
    const v = version("a", seen);
    return { ...v, instance(c: unknown, host: VersionHost) {
      const made = v.instance(c, host);
      return { ...made, async hydrate(s: Parameters<Version["hydrate"]>[0]) { if (!ready) throw new Error("reload failed"); await made.hydrate(s); } };
    } };
  };
  const { fetchImpl } = module({ version: "va", entry: "/v/a-retry" });
  const loader = createLoader(ctx, options(load as LoaderOptions["load"], fetchImpl));
  await loader.start();
  assert.equal(loader.version(), undefined);
  ready = true;
  await (await loader.using()).context(fake({}));
  assert.equal(loader.version(), "va");
});

test("the default import loads a version folder from disk, and a throwing one is refused", async () => {
  const dir = mkdtempSync(join(tmpdir(), "thalamus-loader-"));
  writeFileSync(join(dir, "good.ts"), [
    "export const LOADER_API = 1;",
    "export function instance() { return { context: async () => {}, prompt: async () => {}, compaction: async () => {}, gate() {}, hydrate: async () => {}, retire: async () => {} }; }",
    "export const complete = \"good\";",
  ].join("\n"));
  writeFileSync(join(dir, "bad.ts"), "export const LOADER_API = 1;\nthrow new Error(\"broken\");\nexport const complete = \"bad\";\n");
  const { ctx } = context();
  const errors: string[] = [];
  const { fetchImpl } = module({ version: "vgood", entry: join(dir, "good.ts") });
  const loader = createLoader(ctx, { fetchImpl, onError: (m) => errors.push(m) });
  await loader.start();
  assert.equal(loader.version(), "vgood");
  const bad = createLoader(ctx, { fetchImpl: module({ version: "vbad", entry: join(dir, "bad.ts") }).fetchImpl, onError: (m) => errors.push(m) });
  await bad.start();
  assert.equal(bad.version(), undefined);
  assert.match(errors.join("\n"), /broken/);
});

test("the plugin's own entry is a version the loader can switch to", async () => {
  const entry = await import("../index.ts");
  assert.equal(entry.LOADER_API, 1);
  assert.equal(typeof entry.instance, "function");
  assert.equal(typeof entry.complete, "string");
});
