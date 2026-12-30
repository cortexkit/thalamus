import { homedir } from "node:os";
import { stripVTControlCharacters } from "node:util";
import { Container, Spacer, Text } from "@earendil-works/pi-tui";
import type { Component } from "@earendil-works/pi-tui";
import type { ToolDefinition } from "../../host.ts";

export type Row = Pick<ToolDefinition, "renderCall" | "renderResult">;
export type Call = NonNullable<Row["renderCall"]>;
export type Result = NonNullable<Row["renderResult"]>;
export type ToolResult = Parameters<Result>[0];
export type Options = Parameters<Result>[1];
export type Theme = Parameters<Result>[2];
export type Context = Pick<Parameters<Result>[3], "args" | "lastComponent" | "isError"> & Partial<Pick<Parameters<Result>[3], "keyHint">>;

// Pi keeps the native tool result in its file. The module omits only this member.
export const DISPLAY = "cortexkit/harness-display";
const home = homedir();
const COLLAPSED_ROWS = 5;

// Sanitize only at the screen boundary; the result's content belongs to the model.
export function terminal(value: string): string {
  return stripVTControlCharacters(value).replace(/[\p{Cc}\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]/gu, (c) => c === "\n" ? c : c === "\t" ? "   " : "");
}

export function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value)) return;
  return value as Record<string, unknown>;
}

export function displayDetails(details: unknown): unknown {
  return asRecord(details)?.[DISPLAY];
}

export function asRecordOrEmpty(value: unknown) { return asRecord(value) ?? {}; }
export function asRecords(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.map(asRecord).filter((record) => record !== undefined) : [];
}
export function asString(value: unknown) { return typeof value === "string" ? terminal(value) : undefined; }
export function asNumber(value: unknown) { return typeof value === "number" && Number.isFinite(value) ? value : undefined; }

export function formatValue(value: unknown, depth = 0): string {
  if (depth > 32) return "…";
  if (Array.isArray(value)) return value.map((item) => formatValue(item, depth + 1)).join(", ");
  if (typeof value === "string") return terminal(value);
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  if (value == null) return "—";
  try { return terminal(JSON.stringify(value) ?? "—"); }
  catch { return "—"; }
}

export function formatTimestamp(value: unknown): string | undefined {
  if (typeof value === "string") return terminal(value) || undefined;
  const number = asNumber(value);
  if (number === undefined) return;
  const date = new Date(number > 1_000_000_000_000 ? number : number * 1000);
  return Number.isNaN(date.getTime()) ? String(number) : date.toISOString().replace("T", " ").replace(".000Z", "Z");
}

export function groupByFile<T>(items: T[], path: (item: T) => string | undefined): Map<string, T[]> {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const key = path(item) ?? "(unknown file)";
    const group = groups.get(key);
    if (group) group.push(item);
    else groups.set(key, [item]);
  }
  return groups;
}

export function shortenPath(path: string): string {
  const safe = terminal(path);
  return safe === home || safe.startsWith(`${home}/`) || safe.startsWith(`${home}\\`) ? `~${safe.slice(home.length)}` : safe;
}

export function reuseText(last: Component | undefined) { return last instanceof Text ? last : new Text("", 0, 0); }
export function reuseContainer(last: Component | undefined) { return last instanceof Container ? last : new Container(); }

export function renderToolCall(name: string, summary: string | undefined, theme: Theme, context: Context): Text {
  const text = reuseText(context.lastComponent);
  text.setText(`${theme.fg("toolTitle", theme.bold(name))}${summary ? ` ${summary}` : ""}`);
  return text;
}

export function accentPath(theme: Theme, path: string | undefined): string {
  return path ? theme.fg("accent", shortenPath(path)) : theme.fg("toolOutput", "...");
}

function joinedText(result: ToolResult): string {
  return Array.isArray(result.content) ? result.content.flatMap((part) => part?.type === "text" ? asString(part.text) ?? [] : []).join("\n") : "";
}

export function collectTextContent(result: ToolResult): string {
  return joinedText(result).trim();
}

export function renderErrorResult(result: ToolResult, fallback: string, theme: Theme, context: Context): Text {
  const text = reuseText(context.lastComponent);
  text.setText(`\n${theme.fg("error", collectTextContent(result) || fallback)}`);
  return text;
}

// For an older provider or a kept result, show the model text with Pi's usual preview.
export function fallbackResult(result: ToolResult, options: Options, theme: Theme, context: Context): Text {
  const text = reuseText(context.lastComponent);
  const lines = joinedText(result).split("\n");
  const preview = options.expanded ? lines : lines.slice(0, 10);
  const left = lines.length - preview.length;
  const tone = context.isError ? "error" : "toolOutput";
  const hint = typeof context.keyHint === "function" ? context.keyHint("app.tools.expand", "to expand") : "to expand";
  text.setText(preview.map((line) => theme.fg(tone, line)).join("\n") + (left ? theme.fg("muted", `\n... (${left} more lines, `) + hint + theme.fg("muted", ")") : ""));
  return text;
}

export function renderCollapsedSummary(summary: string, context: Context): Text {
  const text = reuseText(context.lastComponent);
  text.setText(`\n${summary.replace(/\n+/g, " ").trim()}`);
  return text;
}

export function collapsibleResult({ summary, full, expanded, context }: { summary: string; full: Component; expanded?: boolean; context: Context }): Component {
  return expanded || full.render(200).length <= COLLAPSED_ROWS ? full : renderCollapsedSummary(summary, context);
}

export function numberedDiffsExceedCollapseLimit(diffs: readonly { diff?: string }[], rows: number): boolean {
  for (const { diff } of diffs) {
    if (!diff || !/\S/.test(diff)) continue;
    if (++rows > COLLAPSED_ROWS) return true;
    for (let lf = diff.indexOf("\n"); lf !== -1; lf = diff.indexOf("\n", lf + 1)) {
      if (++rows > COLLAPSED_ROWS) return true;
    }
  }
  return false;
}

export function renderSections(sections: string[], context: Context): Container {
  const container = reuseContainer(context.lastComponent);
  container.clear();
  for (const section of sections) {
    if (!section.trim()) continue;
    container.addChild(new Spacer(1));
    container.addChild(new Text(section, 0, 0));
  }
  return container;
}
