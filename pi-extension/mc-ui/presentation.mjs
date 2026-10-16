import { refusal } from "./transport.mjs";

const clean = (text) => String(text).replace(/\x1b\[[0-?]*[ -/]*[@-~]/g, "")
  .replace(/[\x00-\x08\x0b-\x1f\x7f]/g, "");
export function textComponent(text) {
  return { invalidate() {}, render(width) {
    return clean(text).split("\n").map((line) => [...line].slice(0, Math.max(1, width)).join(""));
  } };
}

export function formatRead(model, read, stale = false) {
  if (!read || read.schema_version !== "1") throw refusal("malformed_reply");
  const provenance = read.provenance;
  const heading = `${model}: ${stale ? "stale · " : ""}${read.state} · ${provenance?.authority ?? "unknown"}` +
    ` · source ${provenance?.source ?? "unknown"} · generation ${read.generation} · as of ${read.as_of_ms}`;
  if (read.state !== "available") {
    return `${heading}\n${read.reason ?? read.error?.message ?? "unavailable"}` +
      (read.last_known == null ? "" : `\nstale last-known: ${JSON.stringify(read.last_known)}`);
  }
  if (model === "todos") {
    const items = read.value?.items;
    if (!Array.isArray(items)) throw refusal("malformed_reply", "todos: the saved list is unavailable.");
    if (items.length === 0) return `${heading}\nno todos (known empty snapshot)`;
    const groups = new Map();
    for (const item of items) {
      const group = groups.get(item.state) ?? [];
      group.push(`- ${item.text} [${item.id}; ${item.priority}]`);
      groups.set(item.state, group);
    }
    return `${heading}\n` + [...groups].map(([state, rows]) => `${state} (${rows.length})\n${rows.join("\n")}`).join("\n");
  }
  return `${heading}\n${JSON.stringify(read.value, null, 2)}`;
}

export function footerText(read, stale) {
  if (!read) return "mc: unknown";
  if (stale || read.state !== "available") return `mc: ${stale ? "stale · " : ""}${read.state}`;
  // Magic Context supplies guarded pressure using its own thresholds. An absent measurement
  // means unknown, not zero percent or a healthy context window.
  const pressure = read.value?.guarded_pressure;
  const input = pressure?.input;
  const percent = pressure?.percent;
  const state = read.value?.historian_state ?? read.value?.recomp_state ?? "unknown";
  if (!Number.isFinite(input) || !Number.isFinite(percent)) return `mc: unknown pressure · ${state}`;
  return `mc: ${input} (${percent}%) · ${state}`;
}

export function nativePresentation(pi, { mode = "headless", persistEntries = false, output } = {}) {
  const tui = mode === "tui";
  const durable = tui && persistEntries && typeof pi.registerEntryRenderer === "function" &&
    typeof pi.appendEntry === "function";
  if (durable) pi.registerEntryRenderer("ctx-status", (entry) =>
    textComponent(`${entry.data.title}\n${entry.data.text}`));
  return {
    durable,
    async show(ctx, notice, { overlay = false, persist = false } = {}) {
      const value = { ...notice, title: clean(notice.title), text: clean(notice.text) };
      if (persist && durable) {
        // appendEntry stores a non-message transcript row, excluded from the next provider request.
        // sendMessage would instead add model-visible content even with display:false.
        await pi.appendEntry("ctx-status", value);
        return "persisted";
      }
      if (tui && ctx.hasUI && ctx.ui) {
        if (overlay && typeof ctx.ui.custom === "function") {
          await ctx.ui.custom((_tui, _theme, _keys, done) => ({
            ...textComponent(`${value.title}\n${value.text}\nEsc/Enter to close`),
            handleInput(key) { if (key === "\x1b" || key === "\r" || key === "\n") done(); },
          }), { overlay: true });
        } else if (typeof ctx.ui.notify === "function") {
          await ctx.ui.notify(`${value.title}\n${value.text}`, value.level ?? "info");
        } else throw refusal("ui_notice_unsupported");
        return "shown";
      }
      if (output) await output(value);
      else if (mode === "rpc" && ctx.hasUI && typeof ctx.ui?.notify === "function") {
        await ctx.ui.notify(`${value.title}\n${value.text}`, value.level ?? "info");
      } else if (mode === "headless") {
        process.stderr.write(JSON.stringify({ type: "ctx-status", ...value }) + "\n");
      } else throw refusal("ui_notice_unsupported");
      return "shown";
    },
    footer(ctx, text) {
      if (!ctx) return;
      if (tui && ctx.hasUI) ctx.ui.setFooter?.(text == null ? undefined : () => textComponent(text));
      else if (mode === "rpc" && ctx.hasUI) ctx.ui.setStatus?.("mc", text ?? undefined);
    },
  };
}
