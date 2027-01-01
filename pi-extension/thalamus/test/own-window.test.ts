import assert from "node:assert/strict";
import { test } from "node:test";
import type { ExtensionAPI, ExtensionCommandContext, ExtensionContext } from "../host.ts";
import { createLink } from "../own/link.ts";
import { createPiWindow } from "../own/window.ts";
import { deferred, settled, stubModule, windowCases } from "../../../opencode2-plugin/thalamus/test/own-window-rig.ts";

type Component = { handleInput(data: string): void; render(width: number): string[] };
function build(service: ReturnType<typeof stubModule>, hasUI = true) {
  type Handler = (args: string, ctx: ExtensionCommandContext) => Promise<void>;
  const handlers = new Map<string, Handler>();
  const events = new Map<string, (event: unknown, ctx: ExtensionContext) => void>();
  const pi = {
    on: (event: string, handler: (event: unknown, ctx: ExtensionContext) => void) => { events.set(event, handler); },
    registerCommand: (name: string, binding: { handler: Handler }) => handlers.set(name, binding.handler),
  } as unknown as ExtensionAPI;
  let session = "";
  let footer = "";
  const notices: string[] = [];
  const previews: string[] = [];
  const stderr: string[] = [];
  let component: Component | undefined;
  const palette = { fg: (_tone: string, text: string) => text };
  const ctx = {
    hasUI, mode: hasUI ? "tui" : "rpc", sessionManager: { getSessionId: () => session },
    ui: {
      theme: palette,
      notify: (message: string) => notices.push(message),
      setStatus: (_key: string, next?: string) => { footer = next ?? ""; },
      custom(factory: (tui: unknown, theme: unknown, keys: unknown, done: (value: boolean) => void) => Component) {
        const answer = deferred<boolean>();
        const keys = { matches: (data: string, key: string) =>
          (key === "tui.select.confirm" && data === "\r") || (key === "tui.select.cancel" && data === "\x1b") };
        component = factory({ terminal: { rows: 42 }, requestRender() {} }, palette, keys, answer.resolve);
        const preview = component.render(68).find((line) => /Preview v/.test(line))?.match(/Preview v\d\./)?.[0];
        if (preview) previews.push(preview);
        return answer.promise;
      },
    },
  } as unknown as ExtensionCommandContext;
  const link = createLink({ dial: service.dial, asked: async () => ({}), attach: () => ({ app: "pi" }), chat: () => ({}) });
  const window = createPiWindow(pi, () => false, (line) => { stderr.push(line); });
  window.register();
  return {
    switchTo(id: string) { session = id; window.start(ctx, link); }, finished: () => events.get("agent_end")?.({}, ctx),
    answering: () => events.get("message_start")?.({ message: { role: "assistant" } }, ctx),
    panel: () => footer, previews, notices, stderr,
    answer: (go: boolean) => { if (!go) component?.handleInput("\t"); component?.handleInput("\r"); },
    run: async (name: string, args = "") => { await handlers.get(name)?.(args, ctx); },
    close: () => { component?.handleInput("\x1b"); window.stop(); void link.stop(); },
  };
}

windowCases("Pi", build);

test("Pi's RPC mode emits one line for a command without making a route or drawing", async (t) => {
  const service = stubModule();
  const rig = build(service, false);
  t.after(rig.close);
  rig.switchTo("A");
  await rig.run("ctx-status");
  await settled();
  assert.deepEqual(rig.stderr, ["CortexKit's status and commands need Pi's terminal interface."]);
  assert.equal(rig.panel(), "");
  assert.deepEqual(service.calls, []);
});
