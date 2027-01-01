import type { Plugin } from "@opencode/plugin/tui";
import { WORDS } from "../beside.ts";
import type { Words } from "../beside.ts";
import { createLink } from "../link.ts";
import type { Dial } from "../link.ts";
import { liveDial } from "../live-service.ts";
import { managedProcess } from "../place.ts";
import { commandArgs, commands, simpleStatus, words } from "../status.ts";
import type { CommandName, CommandView, StatusView } from "../status.ts";
import { storeOf } from "../store.ts";
import { VERSION } from "../version.ts";
import { createWindowState, STANDS_ASIDE } from "../window-state.ts";

// The status shows for up to 1.5 seconds that it is being checked.
const WORDS_MS = 500;

type Context = Plugin.Context;
type Parts = { dial?: (folder: string) => Dial; env?: NodeJS.ProcessEnv; argv?: readonly string[] };
type Presentation = {
  watch: (fn: () => void) => void;
  update: (view: StatusView | undefined, session: string | undefined) => void;
  panel: (session: string) => ReturnType<Parameters<Context["ui"]["slot"]>[0]["render"]>;
  dialog: () => ReturnType<Parameters<Context["ui"]["slot"]>[0]["render"]>;
};

const windows = Symbol.for("cortexkit.thalamus-own-window.folders");
const openWindows = () => {
  const marks = globalThis as Record<symbol, Set<string> | undefined>;
  return (marks[windows] ??= new Set());
};

export function setupWindow(ctx: Context, present: Presentation, {
  dial = (folder) => liveDial("opencode2", folder), env = process.env, argv = process.argv,
}: Parts = {}) {
  if (managedProcess(env) || argv.slice(2).includes("attach")) return;
  const store = storeOf(ctx.app.channel, env);
  const folder = (ctx.location ?? ctx.data.location.default())?.directory;
  if (!store || !folder || openWindows().has(folder)) return;
  openWindows().add(folder);

  const notice = (message: string) => ctx.ui.toast.show({ title: words.title, message });
  const link = createLink({
    dial: dial(folder),
    attach: () => {
      if (managedProcess(env)) throw Object.assign(new Error(words.unavailable), { code: "personal_app_unsupported" });
      return { format: 1, app: { harness: "opencode2", version: ctx.app.version, channel: ctx.app.channel }, plugin: VERSION, folder, store, window: true };
    },
    chat: () => ({}),
    asked: async () => { throw new Error(words.unavailable); },
  });
  let current: string | undefined;
  let open = false;
  const told = new Set<string>();
  // Asks the module, unless the part that sees the chats says why CortexKit does nothing here.
  const request: typeof link.appRequest = async (...question) => {
    const { off, hints = [] } = await ctx.client.rpc(WORDS)
      .words({}, { location: { directory: folder }, signal: AbortSignal.timeout(WORDS_MS) }).catch(() => ({})) as Partial<Words>;
    if (off !== undefined) throw Object.assign(new Error(off), { code: STANDS_ASIDE });
    for (const hint of hints) if (!told.has(hint)) { told.add(hint); notice(hint); }
    return link.appRequest(...question);
  };
  const state = createWindowState(request, (view) => present.update(view, current));
  const pick = () => {
    const route = ctx.ui.router.current();
    current = route.type === "session" ? route.sessionID : undefined;
    state.select(current);
  };
  present.watch(pick);
  // OpenCode still lists `session.idle`, but no longer sends it.
  const offEnds = (["session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"] as const)
    .map((type) => ctx.data.on(type, (event) => {
      if (event.data.sessionID === current) void state.refresh();
    }));
  const offStep = ctx.data.on("session.step.started", (event) => {
    if (event.data.sessionID === current) state.answering();
  });
  const offSlot = ctx.ui.slot({ append: "sidebar.content", render: (props) => present.panel(props.sessionID) });
  const showStatus = () => {
    if (open) return;
    open = true;
    ctx.ui.dialog.show(present.dialog, () => { open = false; state.dialog(false); });
    ctx.ui.dialog.set({ size: "medium", centered: true });
    state.dialog(true);
  };

  async function run(name: CommandName, input?: string) {
    if (managedProcess(env)) return;
    pick();
    if (!current) { notice(words.noChat); return; }
    if (name === "ctx-status") { showStatus(); return; }
    const session = current;
    let arg = input?.trim().replace(new RegExp(`^/${name}(?:\\s+|$)`), "") ?? "";
    // The palette has no prompt arguments; offer the same optional argument there.
    if (input === undefined && name !== "ctx-flush") {
      const entered = await ctx.ui.dialog.prompt({ title: commands[name], description: name === "ctx-wrapup" ? words.keepPrompt : words.taskPrompt });
      if (entered === undefined) return;
      pick();
      if (current !== session) { notice(words.changedChat); return; }
      arg = entered;
    }
    const spec = commandArgs(name, arg);
    if (!spec) { notice(words.badKeep); return; }
    const message = ({ sentence, lines }: CommandView) => [sentence, ...lines.map(({ label, value }) => `${label}: ${value}`)].join("\n");
    await state.command(spec, {
      notice,
      show: async (preview) => {
        const info = { title: commands[name], message: message(preview) };
        if (preview.available) return ctx.ui.dialog.confirm({ ...info, label: { confirm: words.go, cancel: words.cancel } });
        await ctx.ui.dialog.alert(info);
        return false;
      },
    });
  }

  ctx.keymap.layer(() => ({
    mode: "global",
    commands: (Object.keys(commands) as CommandName[]).map((name) => ({
      id: `cortexkit.${name}`, title: commands[name], group: words.title, palette: true,
      slash: { name, ...(name === "ctx-wrapup" || name === "ctx-dream" ? { arguments: true as const } : {}) },
      run: (input?: string) => run(name, input).catch(() => notice(words.unavailable)),
    })),
  }));

  return () => {
    openWindows().delete(folder);
    for (const off of offEnds) off();
    offStep();
    offSlot();
    if (open) ctx.ui.dialog.clear();
    state.stop();
    void link.stop();
  };
}

export const noStatus = simpleStatus(words.unavailable);
