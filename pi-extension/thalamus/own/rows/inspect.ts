import { asNumber, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, fallbackResult, renderErrorResult, renderSections, renderToolCall, terminal } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

type InspectTerminalKind = "FRESH" | "PARTIAL" | "INTERRUPTED" | "PHASE-FAILED";

function terminalKind(response: Record<string, unknown>): InspectTerminalKind | undefined {
  for (const value of [
    response.terminal,
    response.outcome,
    response.inspect_outcome,
    response.inspect_terminal,
    response.status,
  ]) {
    if (typeof value !== "string") continue;
    const normalized = value.toUpperCase().replaceAll("_", "-");
    if (
      normalized === "FRESH" ||
      normalized === "PARTIAL" ||
      normalized === "INTERRUPTED" ||
      normalized === "PHASE-FAILED"
    ) {
      return normalized;
    }
  }
  return undefined;
}

type InspectTerminal = { kind: InspectTerminalKind; partialReason?: string; failureReason?: string; failureDetail?: string };

function parseInspectTerminal(payload: unknown): InspectTerminal | undefined {
  const response = asRecord(payload);
  const kind = response && terminalKind(response);
  if (!response || !kind) return;
  return { kind, partialReason: asString(response.partial_reason) ?? "diagnostics unknown", failureReason: asString(response.failure_reason), failureDetail: asString(response.failure_detail) };
}

function renderInspectTerminal(terminal: InspectTerminal, serverText?: string): string {
  // The server owns the status and findings; do not prepend a second status.
  if (serverText?.match(/^(FRESH(?:\n|$)|PARTIAL: |PARTIAL — |INTERRUPTED — |PHASE-FAILED — )/)) {
    return serverText;
  }
  if (terminal.kind === "FRESH" || terminal.kind === "PARTIAL") {
    // FRESH never heads a result whose diagnostics are unknown: that result
    // is PARTIAL, and the header names the producers.
    const header =
      terminal.kind === "PARTIAL"
        ? `PARTIAL — ${terminal.partialReason ?? "diagnostics unknown; retry aft_inspect."}`
        : terminal.kind;
    const lines: string[] = [header];
    if (serverText?.trim()) lines.push(serverText);
    return lines.join("\n");
  }

  if (terminal.kind === "PHASE-FAILED") {
    const detail = compactTerminalField(terminal.failureDetail, "not supplied");
    const reason = compactTerminalField(terminal.failureReason, "not supplied");
    return [
      `PHASE-FAILED — inspect could not complete: ${detail} (${reason}). Retry aft_inspect, or narrow the scope.`,
    ].join("\n");
  }

  return [
    "INTERRUPTED — inspect stopped before it could complete; no fresh snapshot was produced. Retry aft_inspect, or narrow the scope.",
  ].join("\n");
}

function compactTerminalField(value: string | undefined, fallback: string): string {
  let compact = value?.trim().replace(/\s+/g, " ");
  for (const [internal, plain] of [
    ["lsp_start", "starting language servers"],
    ["lsp_quiescence", "waiting for language servers"],
    ["stat_verification", "verifying files are unchanged"],
    ["callgraph_ready", "preparing call analysis"],
    ["tier2_rescan", "running code analysis"],
  ])
    compact = compact?.replaceAll(internal, plain);
  return compact || fallback;
}

function diagnosticsSummaryPart(summary: Record<string, unknown> | undefined): string | undefined {
  const section = asRecord(summary?.diagnostics);
  if (!section) return undefined;
  const errors = asNumber(section.errors);
  const warnings = asNumber(section.warnings);
  const info = asNumber(section.info);
  const hints = asNumber(section.hints);
  if (![errors, warnings, info, hints].some((value) => value !== undefined)) return undefined;
  return `diagnostics ${errors ?? 0} errors/${warnings ?? 0} warnings/${info ?? 0} info/${hints ?? 0} hints`;
}

function diagnosticLocation(diagnostic: Record<string, unknown>): string {
  const file = asString(diagnostic.file) ?? "(unknown file)";
  const line = asNumber(diagnostic.line);
  const column = asNumber(diagnostic.column);
  if (line === undefined) return file;
  if (column === undefined) return `${file}:${line}`;
  return `${file}:${line}:${column}`;
}

function diagnosticsDetailSection(
  details: Record<string, unknown> | undefined,
): string | undefined {
  const diagnostics = asRecords(details?.diagnostics);
  if (diagnostics.length === 0) return undefined;
  return [
    "diagnostics",
    ...diagnostics.map((diagnostic) => {
      const severity = asString(diagnostic.severity) ?? "information";
      const message = asString(diagnostic.message) ?? "(no message)";
      const source = asString(diagnostic.source);
      return `- ${diagnosticLocation(diagnostic)} ${severity} ${message}${source ? ` [${source}]` : ""}`;
    }),
  ].join("\n");
}

function countFrom(summary: Record<string, unknown> | undefined, key: string): number | undefined {
  return asNumber(asRecord(summary?.[key])?.count);
}

function tier2SummaryPart(
  summary: Record<string, unknown> | undefined,
  key: string,
  label: string,
): string {
  const section = asRecord(summary?.[key]);
  const count = asNumber(section?.count);
  return count !== undefined ? `${label} ${count}` : `${label} unavailable`;
}

/** Short basename for a `path:line-line` duplicate occurrence. */
function shortDupOccurrence(entry: string): string {
  const [path] = entry.split(":");
  return path?.split("/").pop() ?? entry;
}

function tier2TopPreview(
  summary: Record<string, unknown> | undefined,
  theme: Theme,
): string | undefined {
  const lines: string[] = [];
  const dupTop = Array.isArray(asRecord(summary?.duplicates)?.top)
    ? (asRecord(summary?.duplicates)?.top as unknown[])
    : [];
  for (const group of dupTop) {
    const record = asRecord(group);
    const files = Array.isArray(record?.files) ? record.files.flatMap((file) => asString(file) ?? []) : [];
    const cost = asNumber(record?.cost);
    if (files.length < 2) continue;
    lines.push(
      `  dup ${shortDupOccurrence(files[0])} ↔ ${shortDupOccurrence(files[1])}${cost !== undefined ? ` (${cost})` : ""}`,
    );
  }
  for (const [key, label] of [
    ["dead_code", "dead"],
    ["unused_exports", "unused"],
  ] as const) {
    const top = Array.isArray(asRecord(summary?.[key])?.top)
      ? (asRecord(summary?.[key])?.top as unknown[])
      : [];
    for (const item of top) {
      const record = asRecord(item);
      const file = asString(record?.file);
      const symbol = asString(record?.symbol);
      if (file && symbol) lines.push(`  ${label} ${symbol} (${file.split("/").pop()})`);
    }
  }
  return lines.length > 0
    ? `${theme.fg("muted", "top findings:")}\n${lines.join("\n")}`
    : undefined;
}

function buildInspectSections(payload: unknown, theme: Theme): string[] {
  const response = asRecord(payload);
  if (!response) return [theme.fg("muted", "No inspect snapshot available.")];
  const summary = asRecord(response.summary);
  const metrics = asRecord(summary?.metrics);
  const parts = [
    `todos ${countFrom(summary, "todos") ?? 0}`,
    diagnosticsSummaryPart(summary),
    `metrics ${asNumber(metrics?.files) ?? 0} files/${asNumber(metrics?.symbols) ?? 0} symbols`,
    tier2SummaryPart(summary, "dead_code", "dead code"),
    tier2SummaryPart(summary, "unused_exports", "unused exports"),
    tier2SummaryPart(summary, "duplicates", "duplicates"),
    tier2SummaryPart(summary, "cycles", "cycles"),
  ].filter((part): part is string => Boolean(part));
  const sections = [theme.fg("accent", parts.join(" · "))];
  const topPreview = tier2TopPreview(summary, theme);
  if (topPreview) sections.push(topPreview);
  const details = asRecord(response.details);
  if (details) {
    const names = Object.keys(details).map(terminal);
    sections.push(
      names.length > 0
        ? `details: ${names.join(", ")}`
        : theme.fg("muted", "No drill-down details returned."),
    );
    const diagnosticsDetails = diagnosticsDetailSection(details);
    if (diagnosticsDetails) sections.push(diagnosticsDetails);
  }
  const text = asString(response.text);
  if (text) sections.push(text);
  return sections;
}

function renderInspectCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const sectionsValue = safeArgs.sections;
  const scopeValue = safeArgs.scope;
  const sections = Array.isArray(sectionsValue)
    ? `${sectionsValue.filter((section) => typeof section === "string").length} sections`
    : asString(sectionsValue);
  const scope = Array.isArray(scopeValue)
    ? `${scopeValue.filter((entry) => typeof entry === "string").length} scopes`
    : asString(scopeValue);
  const topK = asNumber(safeArgs.topK);
  const summary = [sections, scope, topK ? `topK=${topK}` : undefined].filter(Boolean).join(" ");
  return renderToolCall(
    "inspect",
    summary ? theme.fg("toolOutput", summary) : undefined,
    theme,
    context,
  );
}

function renderInspectResult(
  result: ToolResult,
  theme: Theme,
  context: Context,
  options: Options,
) {
  const payload = result.details;
  const terminal = parseInspectTerminal(payload);
  if (terminal) {
    const sections = [renderInspectTerminal(terminal, asString(asRecord(payload)?.text))];
    return collapsibleResult({
      summary: sections[0]?.split("\n")[0] ?? "inspect",
      full: renderSections(sections, context),
      expanded: options.expanded,
      context,
    });
  }
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "inspect failed", theme, context);
  const sections = buildInspectSections(payload, theme);
  return collapsibleResult({
    summary: sections[0] ?? "inspect completed",
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

export const inspectRow: Row = { renderCall: renderInspectCall, renderResult: (result, options, theme, context) => renderInspectResult(result, theme, context, options) };
