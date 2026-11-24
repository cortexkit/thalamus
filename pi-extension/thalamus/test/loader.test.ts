// The Pi loader (loader/index.ts): the version's hooks run behind numbered slots, a switch
// happens only at a run's start after the new version took over the session, and a broken
// version is never loaded, nor tried twice.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createPiLoader, LOADER_ID } from "../loader/index.ts";
import type { LoaderOptions, PiApi, VersionHost } from "../loader/index.ts";

type Handler = (...args: unknown[]) => unknown;

// Pi's extension API as far as the loader uses it: hooks in lists, run as Pi runs one
// extension's hooks (a copy of the list taken when the event starts), and commands by name.
function fakePi() {
  const hooks = new Map<string, Handler[]>();
  const commands = new Map<string, unknown>();
  const pi: PiApi = {
    on(event, handler) {
      const list = hooks.get(event) ?? [];
      list.push(handler);
      hooks.set(event, list);
    },
    registerCommand(name, options) { commands.set(name, options); },
    getSettings: () => ({}),
  };
  async function emit(event: string, ...args: unknown[]) {
    const results: unknown[] = [];
    for (const handler of [...(hooks.get(event) ?? [])]) results.push(await handler(event, ...args));
    return results;
  }
  return { pi, hooks, commands, emit };
}

// A version that registers two run-start hooks and a command, and records what reached it.
function version(name: string, seen: string[], hostOut?: { host?: VersionHost }) {
  return {
    LOADER_API: 1,
    complete: name,
    instance(pi: PiApi, host: VersionHost) {
      if (hostOut) hostOut.host = host;
      seen.push(`${name}:instance`);
      pi.on("before_agent_start", () => { seen.push(`${name}:start1`); });
      pi.on("before_agent_start", () => { seen.push(`${name}:start2`); });
      pi.on("session_start", () => { seen.push(`${name}:session`); });
      pi.registerCommand("thalamus-fork", { name });
      return {
        async hydrate(sessions: { session_id: string }[]) { seen.push(`${name}:hydrate:${sessions.map((s) => s.session_id).join(",")}`); },
        activate() { seen.push(`${name}:activate`); },
        async retire() { seen.push(`${name}:retire`); },
      };
    },
  };
}

const LINK = Symbol.for("thalamus.pi.holder-link.v1");
(globalThis as { [LINK]?: unknown })[LINK] = Object.freeze({ origin: "http://127.0.0.1:1", token: "0".repeat(64) });

function module(named: () => { version: string; entry: string } | undefined, calls: { headers: Record<string, string> }[] = []) {
  return (async (_url: string, init: RequestInit) => {
    calls.push({ headers: init.headers as Record<string, string> });
    return new Response(JSON.stringify({ plugin: named(), sessions: [{ session_id: "pi-session" }] }));
  }) as typeof fetch;
}

const quick = (load: LoaderOptions["load"], fetchImpl: typeof fetch, errors: string[] = []): LoaderOptions =>
  ({ load, fetchImpl, onError: (text) => errors.push(text), sleep: async () => {}, firstLoadMs: 50 });

test("the first version's hooks run behind slots, after the loader's own, and its command is registered", async () => {
  const seen: string[] = [];
  const { pi, hooks, commands, emit } = fakePi();
  const calls: { headers: Record<string, string> }[] = [];
  const loader = createPiLoader(pi, quick(async () => version("a", seen), module(() => ({ version: "va", entry: "/v/a" }), calls)));
  await loader.start();
  assert.equal(loader.version(), "va");
  assert.equal(calls[0]!.headers["x-thalamus-loader"], LOADER_ID);
  // The loader's own run-start hook, then two slots.
  assert.equal(hooks.get("before_agent_start")!.length, 3);
  assert.deepEqual((commands.get("thalamus-fork") as { name: string }).name, "a");
  await emit("session_start", {});
  await emit("before_agent_start", {});
  assert.deepEqual(seen, ["a:instance", "a:activate", "a:session", "a:start1", "a:start2"]);
});

test("a version the module names takes over at the next run's start, before that run's hooks", async () => {
  const seen: string[] = [];
  const { pi, commands, emit } = fakePi();
  const out: { host?: VersionHost } = {};
  let named = { version: "va", entry: "/v/a" };
  const versions: Record<string, ReturnType<typeof version>> = { "/v/a": version("a", seen, out), "/v/b": version("b", seen) };
  const loader = createPiLoader(pi, quick(async (entry) => versions[entry]!, module(() => named)));
  await loader.start();
  // An answer to version a names b. Nothing switches until a run starts.
  named = { version: "vb", entry: "/v/b" };
  out.host!.observe({ plugin: named });
  assert.equal(loader.version(), "va");
  assert.equal((commands.get("thalamus-fork") as { name: string }).name, "a");
  await emit("before_agent_start", { ctx: true });
  assert.equal(loader.version(), "vb");
  assert.equal((commands.get("thalamus-fork") as { name: string }).name, "b");
  assert.deepEqual(seen, [
    "a:instance", "a:activate",
    "b:instance", "b:hydrate:pi-session", "b:activate", "a:retire",
    "b:start1", "b:start2",
  ]);
});

test("a version that can't take over yet leaves the old one in use, with its command", async () => {
  const seen: string[] = [];
  const { pi, commands, emit } = fakePi();
  const out: { host?: VersionHost } = {};
  const broken = version("b", seen);
  const failing = { ...broken, instance(p: PiApi, h: VersionHost) {
    const made = broken.instance(p, h);
    return { ...made, async hydrate() { throw new Error("module away"); } };
  } };
  const versions: Record<string, unknown> = { "/v/a": version("a", seen, out), "/v/b": failing };
  const errors: string[] = [];
  let named = { version: "va", entry: "/v/a" };
  const loader = createPiLoader(pi, quick(async (entry) => versions[entry] as never, module(() => named), errors));
  await loader.start();
  named = { version: "vb", entry: "/v/b" };
  out.host!.observe({ plugin: named });
  await emit("before_agent_start", {});
  assert.equal(loader.version(), "va");
  assert.equal((commands.get("thalamus-fork") as { name: string }).name, "a");
  assert.match(errors.join("\n"), /module away/);
  assert.deepEqual(seen.slice(-2), ["a:start1", "a:start2"]);
});

test("a version that throws while it loads is refused once, reported, and never imported again", async () => {
  const seen: string[] = [];
  const { pi, emit } = fakePi();
  const out: { host?: VersionHost } = {};
  let imports = 0;
  const load = async (entry: string) => {
    if (entry === "/v/a") return version("a", seen, out);
    imports += 1;
    throw new Error("top-level throw");
  };
  const loader = createPiLoader(pi, quick(load as LoaderOptions["load"], module(() => ({ version: "va", entry: "/v/a" }))));
  await loader.start();
  out.host!.observe({ plugin: { version: "vbad", entry: "/v/pi-bad" } });
  await emit("before_agent_start", {});
  await emit("before_agent_start", {});
  assert.equal(imports, 1);
  assert.equal(loader.version(), "va");
  assert.equal(out.host!.headers()["x-thalamus-plugin-failed"], "vbad");
});

test("with no version, a session shuts Pi down, a run is stopped and a tool call is blocked", async () => {
  const { pi, emit } = fakePi();
  const errors: string[] = [];
  const loader = createPiLoader(pi, quick(async () => { throw new Error("never"); }, module(() => undefined), errors));
  await loader.start();
  assert.equal(loader.version(), undefined);
  let shut = false;
  let aborted = false;
  await emit("session_start", { shutdown: () => { shut = true; }, ui: { notify() {} } });
  await emit("before_agent_start", { abort: () => { aborted = true; }, ui: { notify() {} } });
  const blocked = await emit("tool_call", {});
  assert.equal(shut, true);
  assert.equal(aborted, true);
  assert.deepEqual(blocked[0], { block: true, reason: "thalamus_extension_unavailable" });
  assert.match(errors.join("\n"), /named no version/);
});

test("the extension's own entry is a version the loader can load", async () => {
  const entry = await import("../index.ts");
  assert.equal(entry.LOADER_API, 1);
  assert.equal(typeof entry.instance, "function");
  assert.equal(typeof entry.complete, "string");
});
