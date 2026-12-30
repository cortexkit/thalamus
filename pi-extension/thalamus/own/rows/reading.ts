import { accentPath, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, collectTextContent, fallbackResult, renderErrorResult, renderSections, renderToolCall, shortenPath, terminal } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

function zoomTargetLabel(args: unknown): string {
  const safeArgs = asRecordOrEmpty(args);
  if (Array.isArray(safeArgs.batch)) {
    if (safeArgs.batch.length > 1) return `${safeArgs.batch.length} locations`;
    return asString(asRecord(safeArgs.batch[0])?.target) ?? "(no target)";
  }
  return (
    asString(safeArgs.target) ?? asString(safeArgs.path) ?? asString(safeArgs.url) ?? "(no target)"
  );
}

function zoomExtraCallSites(call: Record<string, unknown>): string {
  const extraCount = call.extra_count;
  return typeof extraCount === "number" && Number.isInteger(extraCount) && extraCount > 0
    ? ` +${extraCount}`
    : "";
}

const ZOOM_CALL_ANNOTATION_LIMIT = 15;

function renderZoomAnnotationSection(
  label: string,
  calls: Record<string, unknown>[],
  theme: Theme,
): string {
  const rendered = calls
    .slice(0, ZOOM_CALL_ANNOTATION_LIMIT)
    .map(
      (call) =>
        `  ↳ ${asString(call.name) ?? "(unknown)"}${typeof call.line === "number" ? `:${call.line}` : ""}${zoomExtraCallSites(call)}`,
    );
  if (calls.length > ZOOM_CALL_ANNOTATION_LIMIT) {
    rendered.push(`  +${calls.length - ZOOM_CALL_ANNOTATION_LIMIT} more`);
  }
  return `${theme.fg("muted", label)}\n${rendered.join("\n")}`;
}

function buildOutlineSections(text: string, theme: Theme): string[] {
  const trimmed = text.trim();
  if (!trimmed) return [theme.fg("muted", "No outline available.")];

  const lines = trimmed.split("\n");
  if (lines.length === 1) return [theme.fg("accent", lines[0])];
  return [theme.fg("accent", lines[0]), lines.slice(1).join("\n")];
}

function renderZoomRecord(
  record: Record<string, unknown>,
  targetLabel: string,
  theme: Theme,
): string {
  const name = asString(record.name) ?? "(unknown symbol)";
  const kind = asString(record.kind) ?? "symbol";
  const range = asRecord(record.range);
  const startLine = range && typeof range.start_line === "number" ? range.start_line : undefined;
  const endLine = range && typeof range.end_line === "number" ? range.end_line : undefined;
  const location =
    startLine !== undefined
      ? `${shortenPath(targetLabel)}:${startLine}${endLine && endLine !== startLine ? `-${endLine}` : ""}`
      : shortenPath(targetLabel);
  const lines = [`${theme.fg("accent", name)} ${theme.fg("muted", `[${kind}] ${location}`)}`];

  const content = asString(record.content);
  if (content) {
    lines.push(
      content
        .split("\n")
        .map((line) => `  ${line}`)
        .join("\n"),
    );
  }

  const annotations = asRecord(record.annotations);
  const callsOut = annotations ? asRecords(annotations.calls_out) : [];
  const calledBy = annotations ? asRecords(annotations.called_by) : [];
  if (callsOut.length > 0) {
    lines.push(renderZoomAnnotationSection("calls out", callsOut, theme));
  }
  if (calledBy.length > 0) {
    lines.push(renderZoomAnnotationSection("called_by (this file)", calledBy, theme));
  }

  return lines.join("\n");
}

function buildZoomSections(args: unknown, payload: unknown, theme: Theme): string[] {
  const safeArgs = asRecordOrEmpty(args);
  const batch = asRecord(payload);
  const batchItems = Array.isArray(batch?.targets)
    ? (batch.targets as unknown[])
    : Array.isArray(batch?.symbols)
      ? (batch.symbols as unknown[])
      : Array.isArray(batch?.entries)
        ? (batch.entries as unknown[])
        : null;
  if (batchItems) {
    const header =
      batch?.complete === false ? [theme.fg("warning", "Incomplete zoom results")] : [];
    return [
      ...header,
      ...batchItems.map((item) => {
        const record = asRecord(item);
        if (!record) return theme.fg("muted", "No zoom result available.");
        const response = asRecord(record.response) ?? record;
        const name = asString(record.name) ?? asString(response.name) ?? "(unknown symbol)";
        const itemTargetLabel = asString(record.targetLabel) ?? zoomTargetLabel(safeArgs);
        if (response.success === false || record.success === false) {
          const location = record.targetLabel ? ` in ${shortenPath(itemTargetLabel)}` : "";
          return theme.fg(
            "error",
            `Symbol "${name}" not found${location}: ${asString(response.message) ?? asString(record.error) ?? "zoom failed"}`,
          );
        }
        if (record.response) {
          return renderZoomRecord(
            { ...response, name: asString(response.name) ?? name },
            itemTargetLabel,
            theme,
          );
        }
        const content = asString(record.content);
        if (content) {
          return [
            `${theme.fg("accent", name)} ${theme.fg("muted", shortenPath(itemTargetLabel))}`,
            content,
          ]
            .filter(Boolean)
            .join("\n");
        }
        return renderZoomRecord(record, itemTargetLabel, theme);
      }),
    ];
  }

  const items = Array.isArray(payload) ? payload : payload ? [payload] : [];
  if (items.length === 0) return [theme.fg("muted", "No zoom result available.")];

  return items
    .map((item) => {
      const record = asRecord(item);
      if (!record) return theme.fg("muted", "No zoom result available.");
      return renderZoomRecord(record, zoomTargetLabel(safeArgs), theme);
    })
    .filter(Boolean);
}

function renderOutlineCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const target = safeArgs.target;
  const files = safeArgs.files === true;
  const summary = Array.isArray(target)
    ? theme.fg("accent", `${target.length} ${files ? "directories" : "files"}`)
    : typeof target === "string"
      ? `${accentPath(theme, target)}${files ? " files" : ""}`
      : undefined;
  return renderToolCall("outline", summary, theme, context);
}

function renderOutlineResult(
  result: ToolResult,
  theme: Theme,
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "outline failed", theme, context);
  const sections = buildOutlineSections(collectTextContent(result), theme);
  return collapsibleResult({
    summary: sections[0] ?? "outline completed",
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

function renderZoomCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const entries = Array.isArray(safeArgs.batch) ? safeArgs.batch : [];
  const hasExplicitTarget =
    entries.length > 0 ||
    typeof safeArgs.target === "string" ||
    typeof safeArgs.path === "string" ||
    typeof safeArgs.url === "string";
  // `symbols` accepts string OR string[]; renderer adapts to both shapes.
  const symbols = entries.length === 1 ? asRecord(entries[0])?.symbols : safeArgs.symbols;
  const targets = entries.length > 1 ? entries : safeArgs.targets;
  let summary: string;
  if (typeof symbols === "string") {
    summary = theme.fg("toolOutput", terminal(symbols));
  } else if (Array.isArray(symbols) && symbols.length > 0) {
    summary = theme.fg("toolOutput", `${symbols.length} symbols`);
  } else if (Array.isArray(targets) && targets.length > 0) {
    summary = theme.fg("toolOutput", `${targets.length} targets`);
  } else if (targets && typeof targets === "object" && !Array.isArray(targets)) {
    summary = theme.fg("toolOutput", asString(asRecord(targets)?.symbol) ?? "1 target");
  } else if (hasExplicitTarget) {
    summary = theme.fg("toolOutput", "lines");
  } else {
    summary = "";
  }
  const hasKnownTarget =
    hasExplicitTarget ||
    typeof symbols === "string" ||
    Array.isArray(symbols) ||
    Array.isArray(targets) ||
    asRecord(targets) !== undefined;
  const display = [
    hasKnownTarget ? accentPath(theme, zoomTargetLabel(safeArgs)) : undefined,
    summary || undefined,
  ]
    .filter(Boolean)
    .join(" ");
  return renderToolCall("zoom", display, theme, context);
}

function renderZoomResult(
  result: ToolResult,
  args: unknown,
  theme: Theme,
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "zoom failed", theme, context);
  const sections = buildZoomSections(args, result.details, theme);
  return collapsibleResult({
    summary: sections[0] ?? "zoom completed",
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

export const outlineRow: Row = { renderCall: renderOutlineCall, renderResult: (result, options, theme, context) => renderOutlineResult(result, theme, context, options) };
export const zoomRow: Row = { renderCall: renderZoomCall, renderResult: (result, options, theme, context) => renderZoomResult(result, context.args, theme, context, options) };
