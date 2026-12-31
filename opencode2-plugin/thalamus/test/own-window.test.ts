import assert from "node:assert/strict";
import { test } from "node:test";
import type { Plugin } from "@opencode/plugin/tui";
import type { StatusView } from "../own/status.ts";
import { setupWindow } from "../own/window/plugin.ts";
import { deferred, settled, stubModule, windowCases } from "./own-window-rig.ts";

type Context = Plugin.Context;
type Keymap = ReturnType<Parameters<Context["keymap"]["layer"]>[0]>;

function build(service: ReturnType<typeof stubModule>, env = {}, argv: string[] = [], said = async (): Promise<unknown> => ({ hints: [] })) {
  let selected = "";
  let watched = () => {};
  const events = new Map<string, (event: { data: { sessionID: string } }) => void>();
  const emit = (name: string) => events.get(name)?.({ data: { sessionID: selected } });
  let keymap: Keymap | undefined;
  let view: StatusView | undefined;
  let result: (value: boolean) => void = () => {};
  let end = () => {};
  const previews: string[] = [];
  const notices: string[] = [];
  const poll = () => service.calls.filter(({ method }) => method === "personal.status").length;
  const ctx = {
    app: { version: "2.7.0", channel: "latest" }, client: { rpc: () => ({ words: said }) }, location: { directory: "/work/window-test" },
    data: { on: (name: string, handler: (event: { data: { sessionID: string } }) => void) => { events.set(name, handler); return () => {}; } },
    keymap: { layer: (factory: () => Keymap) => { keymap = factory(); } },
    ui: {
      router: { current: () => selected ? { type: "session", sessionID: selected } : { type: "home" } },
      toast: { show: (options: { message: string }) => notices.push(options.message) },
      slot: () => () => {},
      dialog: {
        show: (_render: () => unknown, close: () => void) => { end = close; },
        set: () => {}, clear: () => end(),
        confirm: ({ message, label }: { message: string; label: unknown }) => {
          assert.deepEqual(label, { confirm: "Go", cancel: "Cancel" });
          previews.push(message);
          const confirmation = deferred<boolean>();
          result = confirmation.resolve;
          return confirmation.promise;
        },
        alert: ({ message }: { message: string }) => { previews.push(message); },
      },
    },
  } as unknown as Context;
  const close = setupWindow(ctx, {
    watch: (fn) => { watched = fn; fn(); }, update: (next) => { view = next; }, panel: () => undefined, dialog: () => undefined,
  }, { dial: () => service.dial, env, argv });
  return {
    switchTo(session: string) { selected = session; watched(); }, finished: () => emit("session.execution.succeeded"), answering: () => emit("session.step.started"),
    panel: () => view?.rows.map(({ label, value }) => [label, value].filter(Boolean).join(" ")).join("\n") ?? "",
    previews, notices, answer: (go: boolean) => result(go), count: poll,
    run: async (name: string, args = "") => { await keymap?.commands?.find(({ slash }) => slash?.name === name)?.run(args); },
    close: () => close?.(), registered: () => keymap?.commands, closeDialog: () => end(),
  };
}

windowCases("OpenCode", build);

test("OpenCode registers no panel or command for a managed launch or a remote attach", () => {
  const service = stubModule();
  assert.equal(build(service, { THALAMUS_MANAGED_HEAD: "yes" }).registered(), undefined);
  assert.equal(build(service, {}, ["bun", "opencode", "attach", "https://elsewhere.invalid"]).registered(), undefined);
  assert.deepEqual(service.calls, []);
});

test("OpenCode's window says why CortexKit does nothing in a folder, and each hint once", async (t) => {
  const service = stubModule();
  const words: { off?: string; hints: string[] } = { off: "An old CortexKit plugin still runs.", hints: ["Restart OpenCode."] };
  const rig = build(service, {}, [], async () => words);
  t.after(rig.close);
  rig.switchTo("A");
  await settled();
  assert.match(rig.panel(), /An old CortexKit plugin still runs\./);
  await rig.run("ctx-flush");
  assert.deepEqual([rig.notices, service.calls], [["An old CortexKit plugin still runs."], []]);
  delete words.off;
  for (const session of ["B", "A"]) { rig.switchTo(session); await settled(); }
  assert.deepEqual(rig.notices.slice(1), ["Restart OpenCode."]);
  assert.match(rig.panel(), /41/);
});

test("OpenCode polls only while the status dialog is open", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const service = stubModule();
  const rig = build(service);
  t.after(rig.close);
  rig.switchTo("A");
  await settled();
  assert.equal(rig.count(), 1);
  t.mock.timers.tick(2_000);
  await settled();
  assert.equal(rig.count(), 1);
  await rig.run("ctx-status");
  await settled();
  assert.equal(rig.count(), 2);
  t.mock.timers.tick(2_000);
  await settled();
  assert.equal(rig.count(), 3);
  rig.closeDialog();
  t.mock.timers.tick(10_000);
  await settled();
  assert.equal(rig.count(), 3);
});

test("OpenCode's panel follows a summary that is written or tried again, and otherwise only gets older", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  const service = stubModule();
  let summaries: Record<string, unknown> = { count: 13, running: true };
  service.status = () => ({ status: { manages: "context", as_of_ms: Date.now(), summaries } });
  const rig = build(service);
  t.after(rig.close);
  const pass = async (ms: number) => { t.mock.timers.tick(ms); await new Promise(setImmediate); await new Promise(setImmediate); };
  rig.switchTo("A");
  await pass(0);
  assert.match(rig.panel(), /writing…/);
  summaries = { count: 13, running: false, waiting: { code: "tried_out", text: "It is tried again by itself." } };
  await pass(10_000);
  assert.match(rig.panel(), /waits: It is tried again by itself\./);
  assert.equal(rig.count(), 2);
  summaries = { count: 14 };
  await pass(60_000);
  assert.doesNotMatch(rig.panel(), /writing|waits/);
  assert.equal(rig.count(), 3);
  for (const minutes of [1, 2, 3]) {
    await pass(60_000);
    assert.match(rig.panel(), new RegExp(`Status age ${minutes}m ago`));
  }
  assert.equal(rig.count(), 3, "getting older asks nothing");
});

test("OpenCode's panel comes back by itself when CortexKit restarts while a summary is written", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  const service = stubModule();
  let answer = (): unknown => ({ status: { manages: "context", as_of_ms: Date.now(), summaries: { count: 13, running: true } } });
  service.status = () => answer() as never;
  const rig = build(service);
  t.after(rig.close);
  const pass = async (ms: number) => { t.mock.timers.tick(ms); await new Promise(setImmediate); await new Promise(setImmediate); };
  rig.switchTo("A");
  await pass(0);
  const writing = answer;
  answer = () => { throw new Error("connection lost"); };
  await pass(10_000);
  assert.doesNotMatch(rig.panel(), /writing/);
  answer = () => ({ status: null, notices: [] });
  await pass(10_000);
  answer = writing;
  await pass(10_000);
  assert.match(rig.panel(), /writing…/);
  assert.equal(rig.count(), 4);

  // A refusal that stands is no reason to go on asking.
  answer = () => { throw Object.assign(new Error("off"), { code: "personal_chats_off" }); };
  await pass(10_000);
  await pass(120_000);
  assert.equal(rig.count(), 5);
});
