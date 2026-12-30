import assert from "node:assert/strict";
import { test } from "node:test";
import type { Dial } from "../own/link.ts";
import { words } from "../own/status.ts";

export const settled = () => new Promise<void>((done) => setImmediate(done));
export function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}
export const snapshot = (used: number) => ({ status: { manages: "context", as_of_ms: Date.now(), usage: { tokens: used, window: 100 } } });
const preview = (version: string) => ({ available: true, version, effect: `Preview ${version}.` });

export function stubModule() {
  const calls: { method: string; args: Record<string, unknown> }[] = [];
  let live = false;
  let mode = "ready";
  const service = {
    calls,
    status: (session: string, _ms: number): Promise<unknown> | unknown =>
      session === "unknown" ? { status: null, reason: "not_started" } : snapshot(session === "A" ? 41 : 78),
    preview: (_args: Record<string, unknown>): Promise<unknown> | unknown => preview("v1"),
    run: (_args: Record<string, unknown>): Promise<unknown> | unknown => ({ outcome: "scheduled" }),
    mode(next: "ready" | "silent" | "away") { mode = next; },
    dial: (async () => ({
      get live() { return live; },
      close() { live = false; },
      async request(method, value, ms): Promise<unknown> {
        const args = value as Record<string, unknown>;
        calls.push({ method, args });
        if (method === "personal.attach") { live = true; return { profile_id: "profile" }; }
        if (method === "personal.status") {
          if (mode === "silent") await new Promise<void>((_, reject) => setTimeout(() => reject(new Error("request deadline")), ms));
          if (mode === "away") { live = false; throw new Error("connection lost"); }
          return service.status(String(args.session_id), ms);
        }
        if (method === "personal.command_preview") return service.preview(args);
        if (method === "personal.command_run") return service.run(args);
        throw new Error(`unexpected request: ${method}`);
      },
    })) satisfies Dial,
  };
  return service;
}

type Rig = {
  switchTo(session: string): void;
  answering(): unknown;
  finished(): unknown;
  panel(): string;
  previews: string[];
  notices: string[];
  answer: (go: boolean) => void;
  run(name: string, args?: string): Promise<void>;
  close: () => void;
};

export function windowCases(app: string, build: (service: ReturnType<typeof stubModule>) => Rig) {
  test(`${app}: silent status doesn't hold the finished-reply hook`, async (t) => {
    const service = stubModule();
    service.mode("silent");
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    assert.equal(rig.finished(), undefined);
    await settled();
    assert.ok(!rig.panel().includes("41%"));
    await new Promise<void>((resolve) => setTimeout(resolve, 1_600));
    assert.equal(rig.panel(), "CortexKit isn't running. This chat works without it.");
    service.mode("ready");
  });

  test(`${app}: away and back, then a chat the module doesn't know`, async (t) => {
    const service = stubModule();
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    await settled();
    assert.match(rig.panel(), /41%/);
    service.mode("away");
    rig.finished();
    await settled();
    assert.equal(rig.panel(), words.away);
    service.mode("ready");
    rig.finished();
    await settled();
    assert.match(rig.panel(), /41%/);
    rig.switchTo("unknown");
    await settled();
    assert.equal(rig.panel(), words.notStarted);
    assert.equal(service.calls.filter(({ method }) => method === "personal.attach").length, 2);
    assert.ok(!service.calls.some(({ method }) => method === "personal.open"));
  });

  test(`${app}: a new chat's first turn brings its numbers before the turn ends`, async (t) => {
    const service = stubModule();
    let begun = false;
    service.status = () => begun ? snapshot(41) : { status: null, reason: "not_started" };
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    await settled();
    assert.equal(rig.panel(), words.notStarted);
    begun = true;
    for (let step = 0; step < 3; step++) { rig.answering(); await settled(); }
    assert.match(rig.panel(), /41%/);
    assert.equal(service.calls.filter(({ method }) => method === "personal.status").length, 2, "later steps ask nothing");
  });

  test(`${app}: the first chat's late numbers never replace the second chat's numbers`, async (t) => {
    const service = stubModule();
    const first = deferred<unknown>();
    service.status = (session) => session === "A" ? first.promise : snapshot(78);
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    await settled();
    rig.switchTo("B");
    await settled();
    assert.match(rig.panel(), /78%/);
    first.resolve(snapshot(41));
    await settled();
    assert.match(rig.panel(), /78%/);
    assert.doesNotMatch(rig.panel(), /41%/);
    assert.deepEqual(service.calls.filter(({ method }) => method === "personal.status").map(({ args }) => args.session_id), ["A", "B"]);
  });

  for (const change of ["refused", "before run", "run reply"] as const) {
    test(`${app}: ${change} stale preview needs a fresh confirmation`, async (t) => {
      const service = stubModule();
      let n = 0;
      const allowedBeforeStale = change === "before run" ? 1 : 2;
      service.preview = () => preview(++n <= allowedBeforeStale ? "v1" : "v2");
      service.run = (params) => {
        if (change === "refused" && params.version === "v1") throw Object.assign(new Error(), { code: "preview_stale" });
        if (change === "run reply" && params.version === "v1") return { outcome: "preview_stale", version: "v2" };
        return { outcome: "scheduled" };
      };
      const rig = build(service);
      t.after(rig.close);
      rig.switchTo("A");
      const run = rig.run("ctx-wrapup", "25");
      await settled();
      assert.deepEqual(rig.previews, ["Preview v1."]);
      rig.answer(true);
      await settled();
      assert.deepEqual(rig.previews, ["Preview v1.", "Preview v2."]);
      const sent = () => service.calls.filter(({ method }) => method === "personal.command_run").map(({ args }) => args);
      assert.deepEqual(sent().map(({ version }) => version), change === "before run" ? [] : ["v1"]);
      rig.answer(true);
      await run;
      const runs = sent();
      assert.equal(runs.at(-1)?.version, "v2");
      assert.match(String(runs.at(-1)?.invocation_id), /^[0-9a-f-]{36}$/);
      assert.equal(new Set(runs.map(({ invocation_id }) => invocation_id)).size, runs.length);
      assert.deepEqual(runs.at(-1)?.args, { messages_to_keep: 25 });
      assert.equal(runs.at(-1)?.command, "wrapup");
      assert.deepEqual(rig.notices, ["CortexKit scheduled the change."]);
    });
  }

  test(`${app}: loss during a run gets an unknown-outcome notice and no retry`, async (t) => {
    const service = stubModule();
    service.run = () => { throw Object.assign(new Error("socket closed"), { code: "route_closed", closeReason: "connection_lost" }); };
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    const run = rig.run("ctx-dream", "verify");
    await settled();
    rig.answer(true);
    await run;
    const runs = service.calls.filter(({ method }) => method === "personal.command_run");
    assert.equal(runs.length, 1);
    assert.equal(runs[0].args.command, "dreamer_run_now");
    assert.deepEqual(runs[0].args.args, { task: "verify" });
    assert.deepEqual(rig.notices, ["The connection was lost. The outcome isn't known; the command wasn't repeated."]);
  });

  test(`${app}: cancelling a preview never runs the command`, async (t) => {
    const service = stubModule();
    const rig = build(service);
    t.after(rig.close);
    rig.switchTo("A");
    const run = rig.run("ctx-dream", "");
    await settled();
    assert.deepEqual(rig.previews, ["Preview v1."]);
    rig.answer(false);
    await run;
    assert.deepEqual(service.calls.find(({ method }) => method === "personal.command_preview")?.args,
      { session_id: "A", command: "dreamer_run_all", args: {} });
    assert.ok(!service.calls.some(({ method }) => method === "personal.command_run"));
  });
}
