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
    switchTo(session: string) { selected = session; watched(); }, finished: () => emit("session.idle"), answering: () => emit("session.step.started"),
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
