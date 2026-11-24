import assert from "node:assert/strict";
import test from "node:test";
import { registerHead } from "../head/bootstrap.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { ExtensionAPI, ExtensionContext } from "../host.ts";
import { createPiLoader } from "../loader/index.ts";
import type { PiApi } from "../loader/index.ts";
import type { OpenState } from "../wire.ts";

const link = { origin: "http://127.0.0.1:1234", token: "a".repeat(64) };

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

function fakePi() {
  const hooks = new Map();
  const pi = {
    on: (event: string, listener: (...args: any[]) => unknown) => { hooks.set(event, listener); },
    registerCommand() {},
    getAllTools: () => [], getCommands: () => [],
    getSettings: () => ({ compaction: { enabled: false }, cacheWarming: "off" }),
  };
  return { pi, hooks };
}

test("the loader does not activate a candidate an answer superseded", async () => {
  const { pi, hooks } = fakePi();
  const linkKey = Symbol.for("thalamus.pi.holder-link.v1");
  const shared = globalThis as { [linkKey]?: typeof link };
  shared[linkKey] = link;
  const loaded: string[] = [];
  const plan = (name: string) => ({ version: name, entry: name });
  let answer = "A";
  const loader = createPiLoader(pi satisfies PiApi, {
    fetchImpl: async () => Response.json({ plugin: plan(answer), sessions: [{ session_id: "one" }] }),
    load: async (entry) => ({ complete: entry, LOADER_API: 1, instance: () => ({
      hydrate: async () => {}, activate: () => { loaded.push(entry); }, retire: async () => {},
    }) }),
  });
  try {
    await loader.start();
    loader.host.observe({ plugin: plan("B") });
    answer = "C";
    await hooks.get("before_agent_start")!({}, {});
    assert.deepEqual(loaded, ["A", "C"]);
    assert.equal(loader.version(), "C");
  } finally {
    delete shared[linkKey];
  }
});

test("an adoption answered after shutdown closes the candidate without publishing it", async () => {
  const old = fakePi();
  const candidate = fakePi();
  const id = "one";
  const first: OpenState = { run_control: "rpc" } as OpenState;
  const ctx = {
    sessionManager: { getSessionId: () => id, getSessionFile: () => "/session.jsonl" },
    cwd: "/project", ui: { notify() {} }, shutdown() {},
  } as unknown as ExtensionContext;
  const pending = deferred<OpenState>();
  let oldClosed = 0;
  let candidateClosed = 0;
  const active = registerHead(old.pi as unknown as ExtensionAPI, {
    launch: "b".repeat(64), holder: { link }, readVersion: async () => "1.6.0",
    connect: () => ({ open: async () => first, close: () => { oldClosed++; } }) as unknown as HeadConnection,
  });
  const takeover = registerHead(candidate.pi as unknown as ExtensionAPI, {
    holder: { link },
    connect: () => ({ open: () => pending.promise, close: () => { candidateClosed++; } }) as unknown as HeadConnection,
  });
  old.hooks.get("session_start")!({}, ctx);
  await active.opened(id);
  assert.ok(active.session(id));
  const adopting = takeover.adopt(id, ctx);
  old.hooks.get("session_shutdown")!({}, ctx);
  pending.resolve(first);
  await assert.rejects(adopting, { code: "pi_session_not_attached" });
  assert.equal(takeover.session(id), undefined);
  assert.equal(oldClosed, 1);
  assert.equal(candidateClosed, 1);
});
