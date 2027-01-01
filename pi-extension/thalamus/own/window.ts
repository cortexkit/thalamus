import type { ExtensionAPI, ExtensionContext } from "../host.ts";
import type { Link } from "./link.ts";
import { commandArgs, commands, simpleStatus, words } from "./status.ts";
import type { CommandName, CommandView, Row, StatusView, Tone } from "./status.ts";
import { createWindowState } from "./window-state.ts";

const KEY = "cortexkit-own";
const tones = { text: "text", accent: "accent", muted: "muted", warning: "warning", error: "error" } as const;
type Theme = ExtensionContext["ui"]["theme"];
type Line = { text: string; tone: Tone };
const interactive = (ctx: ExtensionContext) => ctx.hasUI && ctx.mode === "tui";
const safe = (value: string) => value.replace(/[\x00-\x1f\x7f-\x9f]/g, " ");
const cells = (s: string) => [...s].length;

function wrap(value: string, width: number) {
  const lines: string[] = [];
  let line = "";
  for (const word of safe(value).trim().split(/\s+/)) {
    if (line && cells(`${line} ${word}`) > width) { lines.push(line); line = ""; }
    if (cells(word) > width) {
      const chars = [...word];
      while (chars.length > width) lines.push(chars.splice(0, width).join(""));
      line = chars.join("");
    } else line = line ? `${line} ${word}` : word;
  }
  return [...lines, line];
}

function drawRow({ label, value, tone, share }: Row, width: number): Line[] {
  const left = safe(label);
  const right = safe(value);
  const pad = width - cells(left) - cells(right);
  const strings = left && right && pad > 1 && left !== words.warning && !right.includes(words.waiting)
    ? [`${left}${" ".repeat(pad)}${right}`] : wrap([left, right].filter(Boolean).join(" "), width);
  if (label === words.title && share !== undefined) {
    const fill = Math.round(Math.max(0, Math.min(1, share)) * width);
    strings.push(`${"█".repeat(fill)}${"░".repeat(width - fill)}`);
  }
  return strings.map((text) => ({ text, tone }));
}

function overlay(ctx: ExtensionContext, content: (width: number) => Line[], confirm?: boolean, mounted?: (redraw: () => void) => void) {
  return ctx.ui.custom<boolean>((tui, theme, keys, done) => {
    let offset = 0;
    let maxOffset = 0;
    // As in OpenCode: the person has just typed the command.
    let go = true;
    mounted?.(() => tui.requestRender());
    return {
      render(width) {
        const inner = Math.max(1, width - 2);
        const lines = content(inner);
        const capacity = Math.max(1, Math.floor(tui.terminal.rows * 0.9) - 3);
        maxOffset = Math.max(0, lines.length - capacity);
        offset = Math.min(offset, maxOffset);
        const footer = confirm ? `${go ? "› " : "  "}${words.go}     ${go ? "  " : "› "}${words.cancel}`
          : maxOffset ? `${words.close}${words.separator}${words.scroll}` : words.close;
        const fill = (line: string) => line + " ".repeat(Math.max(0, inner - cells(line)));
        const edge = (s: string) => theme.fg("borderMuted", s);
        return [edge(`╭${"─".repeat(inner)}╮`), ...lines.slice(offset, offset + capacity).map(({ text, tone }) =>
          `${edge("│")}${theme.fg(tones[tone], fill(text))}${edge("│")}`),
        `${edge("│")}${theme.fg("muted", fill(footer))}${edge("│")}`, edge(`╰${"─".repeat(inner)}╯`)];
      },
      handleInput(data) {
        if (keys.matches(data, "tui.select.cancel")) { done(false); return; }
        if (confirm && keys.matches(data, "tui.select.confirm")) { done(go); return; }
        if (confirm && (data === "\t" || data === "\x1b[Z" || keys.matches(data, "tui.editor.cursorLeft") || keys.matches(data, "tui.editor.cursorRight"))) go = !go;
        if (keys.matches(data, "tui.select.up")) offset = Math.max(0, offset - 1);
        if (keys.matches(data, "tui.select.down")) offset = Math.min(maxOffset, offset + 1);
        if (keys.matches(data, "tui.select.pageUp")) offset = Math.max(0, offset - 10);
        if (keys.matches(data, "tui.select.pageDown")) offset = Math.min(maxOffset, offset + 10);
        tui.requestRender();
      },
      invalidate() {},
    };
  }, { overlay: true, overlayOptions: { width: "80%", maxHeight: "90%" } });
}

function dialogRows(view: StatusView, width: number) {
  const lines = view.rows.flatMap((row) => drawRow(row, width));
  for (const { title, rows } of view.sections) {
    lines.push({ text: "", tone: "text" }, { text: title, tone: "accent" }, ...rows.flatMap((row) => drawRow(row, width)));
  }
  return lines;
}

export function createPiWindow(pi: Pick<ExtensionAPI, "on" | "registerCommand">, quiet: () => boolean,
  writeLine = (line: string) => { process.stderr.write(`${line}\n`); }) {
  let ui: ExtensionContext["ui"] | undefined;
  let app: Link | undefined;
  let view: StatusView | undefined;
  let redraw: (() => void) | undefined;
  let registered = false;
  const state = createWindowState((method, params, timeout) => {
    if (quiet() || !app) return Promise.reject(Object.assign(new Error(words.away), { unsent: true }));
    return app.appRequest(method, params, timeout);
  }, (next) => {
    view = next;
    const line = next?.line;
    ui?.setStatus?.(KEY, line ? paint(ui.theme, line) : undefined);
    redraw?.();
  });
  const paint = (theme: Theme | undefined, { label, value, tone }: Row) => {
    const text = safe([label, value].filter(Boolean).join(" "));
    return theme?.fg(tones[tone], text) ?? text;
  };

  async function run(name: CommandName, args: string, ctx: ExtensionContext) {
    if (quiet()) return;
    if (!interactive(ctx)) { writeLine(words.noUI); return; }
    const notice = (text: string) => ctx.ui.notify(text, "info");
    if (!app) { notice(words.away); return; }
    if (name === "ctx-status") {
      state.dialog(true);
      try { await overlay(ctx, (width) => dialogRows(view ?? simpleStatus(words.unavailable), width), false, (fn) => { redraw = fn; }); }
      finally { redraw = undefined; state.dialog(false); }
      return;
    }
    const spec = commandArgs(name, args);
    if (!spec) { notice(words.badKeep); return; }
    const lines = ({ sentence, lines }: CommandView, width: number): Line[] => [
      { text: commands[name], tone: "accent" },
      ...wrap(sentence, width).map((text): Line => ({ text, tone: "text" })),
      ...lines.flatMap((row) => drawRow(row, width)),
    ];
    await state.command(spec, { notice, show: (preview) => overlay(ctx, (width) => lines(preview, width), preview.available) });
  }

  return {
    get registered() { return registered; },
    register() {
      if (registered || quiet()) return;
      registered = true;
      for (const name of Object.keys(commands) as CommandName[]) {
        pi.registerCommand(name, { description: commands[name], handler: async (args, ctx) => {
          try { await run(name, args, ctx); }
          catch { if (interactive(ctx)) ctx.ui.notify(words.unavailable, "warning"); }
        } });
      }
      pi.on("message_start", ({ message }, ctx) => { if (message.role === "assistant" && interactive(ctx) && !quiet()) state.answering(); });
      pi.on("agent_end", (_event, ctx) => { if (interactive(ctx) && !quiet()) void state.refresh(); });
    },
    start(ctx: ExtensionContext, link: Link | undefined) {
      app = link;
      if (!interactive(ctx) || quiet() || !registered || !app) return;
      ui = ctx.ui;
      state.select(ctx.sessionManager.getSessionId());
    },
    stop() { state.stop(); ui = undefined; app = undefined; redraw = undefined; },
  };
}
