import { asRecord, collapsibleResult, collectTextContent, fallbackResult, renderErrorResult, renderSections, renderToolCall } from "./shared.ts";
import type { Context, Options, Row } from "./shared.ts";

function renderConflictCall(
  theme: Parameters<typeof renderToolCall>[2],
  context: Context,
) {
  return renderToolCall("conflicts", undefined, theme, context);
}

function buildConflictSections(text: string): string[] {
  const trimmed = text.trim();
  if (!trimmed) return ["No merge conflicts found."];

  const [header, ...rest] = trimmed.split(/\n\n+/);
  const match = header.match(/^(\d+)\s+files?,\s+(\d+)\s+conflicts?/i);
  const sections = [
    match
      ? `${match[1]} conflicted file${match[1] === "1" ? "" : "s"} · ${match[2]} region${match[2] === "1" ? "" : "s"}`
      : header,
  ];

  if (rest.length === 0) return sections;
  sections.push(...rest.map((section) => section.trim()).filter(Boolean));
  return sections;
}

function renderConflictResult(
  text: string,
  theme: Parameters<typeof renderToolCall>[2],
  context: Context,
  options: Options,
) {
  const sections = buildConflictSections(text).map((section, index) =>
    index === 0 ? theme.fg("warning", section) : section,
  );
  return collapsibleResult({
    summary: sections[0] ?? "No merge conflicts found.",
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

function renderConflictToolResult(
  result: Parameters<typeof renderErrorResult>[0],
  theme: Parameters<typeof renderToolCall>[2],
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "conflicts failed", theme, context);
  return renderConflictResult(collectTextContent(result), theme, context, options);
}

export const conflictsRow: Row = { renderCall: (_args, theme, context) => renderConflictCall(theme, context), renderResult: (result, options, theme, context) => renderConflictToolResult(result, theme, context, options) };
