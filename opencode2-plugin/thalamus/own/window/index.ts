import type { Plugin } from "@opencode/plugin/tui";
import { createElement, insert, spread } from "@opentui/solid";
import { createEffect, createSignal } from "solid-js";
import { words } from "../status.ts";
import type { Row, StatusView, Tone } from "../status.ts";
import { noStatus, setupWindow } from "./plugin.ts";

type Context = Plugin.Context;

// The loader imports this file by absolute path, so don't depend on a JSX transform.
function node(tag: string, props: Record<string, unknown> = {}, children?: unknown) {
  const el = createElement(tag);
  spread(el, props, true);
  if (children !== undefined) insert(el, children);
  return el;
}

function colour(ctx: Context, tone: Tone) {
  switch (tone) {
    case "text": return ctx.theme.text.base;
    case "muted": return ctx.theme.text.muted;
    case "accent": return ctx.theme.text.feedback.info.base;
    case "warning": return ctx.theme.text.feedback.warning.base;
    case "error": return ctx.theme.text.feedback.error.base;
  }
}

function text(ctx: Context, value: string, tone: Tone, props: Record<string, unknown> = {}) {
  return node("text", { fg: colour(ctx, tone), wrapMode: "word", ...props }, value);
}

function drawRow(ctx: Context, row: Row) {
  const { label, value, tone } = row;
  if (!label || !value) return text(ctx, label || value, tone);
  if (label === words.warning || label === words.summaries && value.includes(words.waiting)) {
    return text(ctx, `${label} ${value}`, tone);
  }
  return node("box", { flexDirection: "row", justifyContent: "space-between", gap: 1 }, [
    text(ctx, label, tone, { flexShrink: 0 }),
    text(ctx, value, tone, { flexShrink: 1 }),
  ]);
}

function bar(ctx: Context, share: number, tone: Tone) {
  const fill = Math.round(Math.max(0, Math.min(1, share)) * 100);
  return node("box", { width: "100%", height: 1, backgroundColor: ctx.theme.text.muted }, [
    node("box", { width: `${fill}%`, height: 1, backgroundColor: colour(ctx, tone) }),
  ]);
}

function rows(ctx: Context, view: StatusView, detail: boolean) {
  const rendered = view.rows.flatMap((row, i) => [drawRow(ctx, row), ...(i === 0 && row.share !== undefined ? [bar(ctx, row.share, row.tone)] : [])]);
  if (detail) {
    for (const section of view.sections) {
      rendered.push(node("box", { marginTop: 1, flexDirection: "column" }, [
        text(ctx, section.title, "accent"), ...section.rows.map((row) => drawRow(ctx, row)),
      ]));
    }
  }
  return rendered;
}

export default {
  id: "cortexkit.thalamus-own-window",
  setup(ctx) {
    const [current, update] = createSignal<{ view: StatusView | undefined; session: string | undefined }>();
    return setupWindow(ctx, {
      watch: (fn) => { createEffect(fn); },
      update: (view, session) => { update({ view, session }); },
      panel: (session) => {
        const view = current()?.session === session ? current()?.view : undefined;
        return view && node("box", { flexDirection: "column" }, rows(ctx, view, false));
      },
      dialog: () => node("box", {
        width: "100%", padding: 1, flexDirection: "column",
        backgroundColor: ctx.theme.background.raised.base, border: true, borderStyle: "rounded", borderColor: ctx.theme.border.base,
      }, [node("scrollbox", {
        maxHeight: Math.max(4, ctx.renderer.height - 10), scrollbarOptions: { visible: false }, focused: true,
      }, () => [...rows(ctx, current()?.view ?? noStatus, true),
        node("box", { marginTop: 1 }, [text(ctx, words.close, "muted")])])]),
    });
  },
} satisfies Plugin.Definition;
