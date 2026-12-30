import { accentPath, asNumber, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, fallbackResult, renderErrorResult, renderSections, renderToolCall, shortenPath } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

const UNRESOLVED_SUMMARY_NAME_LIMIT = 10;

function asBoolean(value: unknown) {
  return typeof value === "boolean" ? value : undefined;
}
function joinNonEmpty(parts: (string | undefined)[], separator = " · ") {
  return parts.filter((part) => Boolean(part && part.length > 0)).join(separator);
}
function treeLine(depth: number, text: string) {
  return `${"  ".repeat(depth)}${depth === 0 ? "" : "↳ "}${text}`;
}
function nameMatchEdgeMarker(record: Record<string, unknown>, theme: Theme) {
  return asString(record.resolved_by) === "name_match" ? ` ${theme.fg("warning", "~")}` : "";
}
function isUnresolvedLeaf(node: Record<string, unknown>) {
  return node.resolved === false && asRecords(node.children).length === 0;
}
function unresolvedSummaryText(nodes: Record<string, unknown>[]) {
  const distinctNames = [];
  const seen = new Set<string>();
  for (const node of nodes) {
    const name = asString(node.name) ?? "(unknown)";
    if (seen.has(name))
      continue;
    seen.add(name);
    distinctNames.push(name);
  }
  const displayed = distinctNames.slice(0, UNRESOLVED_SUMMARY_NAME_LIMIT);
  const hidden = distinctNames.length - displayed.length;
  const names = hidden > 0 ? `${displayed.join(", ")}, … (+${hidden} more)` : displayed.join(", ");
  const noun = nodes.length === 1 ? "call" : "calls";
  return `+ ${nodes.length} unresolved external ${noun}: ${names}`;
}
function renderCallTreeNode(node: Record<string, unknown>, depth: number, lines: string[], theme: Theme, options: { includeUnresolved: boolean }) {
  if (depth > 128) return;
  const name = asString(node.name) ?? "(unknown)";
  const file = shortenPath(asString(node.file) ?? "(unknown file)");
  const line = asNumber(node.line);
  const unresolved = node.resolved === false ? ` ${theme.fg("warning", "[unresolved]")}` : "";
  const nameMatch = nameMatchEdgeMarker(node, theme);
  const location = line !== undefined ? `[${file}:${line}]` : `[${file}]`;
  lines.push(treeLine(depth, `${name} ${location}${unresolved}${nameMatch}`));
  const children = asRecords(node.children);
  if (options.includeUnresolved) {
    children.forEach((child) => {
      renderCallTreeNode(child, depth + 1, lines, theme, options);
    });
    return;
  }
  const unresolvedLeaves = children.filter(isUnresolvedLeaf);
  if (unresolvedLeaves.length === 0) {
    children.forEach((child) => {
      renderCallTreeNode(child, depth + 1, lines, theme, options);
    });
    return;
  }
  const unresolvedLeafSet = new Set(unresolvedLeaves);
  let summaryInserted = false;
  children.forEach((child) => {
    if (unresolvedLeafSet.has(child)) {
      if (!summaryInserted) {
        lines.push(treeLine(depth + 1, theme.fg("warning", unresolvedSummaryText(unresolvedLeaves))));
        summaryInserted = true;
      }
      return;
    }
    renderCallTreeNode(child, depth + 1, lines, theme, options);
  });
}
function depthWarning(response: Record<string, unknown>, theme: Theme, depthField = "depth_limited", truncatedField = "truncated") {
  const limited = asBoolean(response[depthField]);
  const truncated = asNumber(response[truncatedField]) ?? 0;
  if (!limited && truncated === 0)
    return "";
  const detail = truncated > 0 ? `, ${truncated} truncated` : "";
  return theme.fg("warning", `(depth limited${detail})`);
}
function hubSummaryLine(response: Record<string, unknown>, theme: Theme) {
  const summary = asRecord(response.hub_summary);
  const message = summary ? asString(summary.message) : undefined;
  return message ? theme.fg("warning", message) : undefined;
}
function renderTracePath(path: Record<string, unknown>, index: number, lines: string[], theme: Theme) {
  lines.push(`Path ${index + 1}`);
  asRecords(path.hops).forEach((hop, hopIndex) => {
    const symbol = asString(hop.symbol) ?? "(unknown)";
    const file = shortenPath(asString(hop.file) ?? "(unknown file)");
    const line = asNumber(hop.line);
    const entry = hop.is_entry_point === true ? " [entry]" : "";
    const nameMatch = nameMatchEdgeMarker(hop, theme);
    lines.push(treeLine(hopIndex + 1, `${symbol}${entry} ${line !== undefined ? `[${file}:${line}]` : `[${file}]`}${nameMatch}`));
  });
}
function renderCallersGroupLines(group: Record<string, unknown>, theme: Theme, callbackLabel: string) {
  const file = shortenPath(asString(group.file) ?? "(unknown file)");
  const lines = [theme.fg("accent", file)];
  const callers = asRecords(group.callers);
  const bySymbolProvenance = new Map<string, number[]>();
  for (const caller of callers) {
    const symbol = asString(caller.symbol) ?? "(unknown)";
    const via = asString(caller.via) ?? "";
    const relation = asString(caller.relation) ?? "";
    const provenanceKey = asString(caller.resolved_by) === "name_match" ? `${symbol}\x00${via}\x00${relation}\x00name_match` : `${symbol}\x00${via}\x00${relation}\x00exact`;
    const line = asNumber(caller.line);
    const bucket = bySymbolProvenance.get(provenanceKey) ?? [];
    if (line !== undefined)
      bucket.push(line);
    bySymbolProvenance.set(provenanceKey, bucket);
  }
  const keys = [...bySymbolProvenance.keys()].sort();
  for (const key of keys) {
    const [symbol = "(unknown)", via = "", relation = ""] = key.split("\x00");
    const isNameMatch = key.endsWith("\x00name_match");
    const lineNums = (bySymbolProvenance.get(key) ?? []).sort((a, b) => a - b);
    const linePart = lineNums.length > 0 ? lineNums.map(String).join(", ") : "?";
    const marker = isNameMatch ? ` ${theme.fg("warning", "~")}` : "";
    const viaPart = via ? ` via ${via}` : "";
    const reference = relation === "callback_reference" ? callbackLabel : "";
    lines.push(`  ↳ ${symbol}:${linePart}${marker}${viaPart}${reference}`);
  }
  return lines;
}
function callbackReferenceCountSuffix(record: Record<string, unknown>) {
  const count = asNumber(record.callback_dependencies) ?? 0;
  return count > 0 ? ` (${count} by callback reference)` : "";
}
function formatCallgraphSections(op: string, response: unknown, theme: Theme, options: { includeUnresolved: boolean }): string[] {
  const record = asRecord(response);
  if (!record)
    return [theme.fg("muted", "No navigation result.")];
  if (op === "call_tree") {
    const lines: string[] = [];
    renderCallTreeNode(record, 0, lines, theme, options);
    const warning = depthWarning(record, theme);
    if (warning)
      lines.push(warning);
    return lines.length > 0 ? lines : [theme.fg("muted", "No call tree available.")];
  }
  if (op === "callers") {
    const groups = asRecords(record.callers);
    const warning = depthWarning(record, theme);
    const hubSummary = hubSummaryLine(record, theme);
    const hiddenTests = asNumber(record.hidden_test_callers) ?? 0;
    const total = (asNumber(record.total_callers) ?? 0) - hiddenTests;
    const callbackNote = callbackReferenceCountSuffix(record);
    const sections = [
      joinNonEmpty([
        theme.fg("success", `${total} caller${total === 1 ? "" : "s"}${callbackNote}`),
        theme.fg("muted", `${groups.length} file group${groups.length === 1 ? "" : "s"}`),
        warning
      ])
    ];
    const incompleteReason = asString(record.incomplete_reason);
    if (incompleteReason)
      sections.unshift(theme.fg("warning", incompleteReason));
    const testFilterNote = asString(record.test_filter_note);
    if (testFilterNote)
      sections.unshift(theme.fg("warning", testFilterNote));
    if (hubSummary)
      sections.push(hubSummary);
    groups.forEach((group) => {
      sections.push(renderCallersGroupLines(group, theme, asString(record.callback_reference_label) ?? "").join("\n"));
    });
    if (hiddenTests > 0)
      sections.push(theme.fg("muted", `${hiddenTests} callers in tests hidden — includeTests: true shows them`));
    const macroNote = asString(asRecord(record.macro_note)?.message);
    if (macroNote)
      sections.push(theme.fg("warning", macroNote));
    return sections;
  }
  if (op === "trace_to_symbol") {
    const path = asRecords(record.path);
    const complete = asBoolean(record.complete);
    const reason = asString(record.reason);
    if (path.length === 0) {
      const prefix = complete === false ? theme.fg("warning", "No complete path") : theme.fg("muted", "No path");
      return [`${prefix}${reason ? ` (${reason})` : ""}`];
    }
    const lines = [theme.fg("success", `${path.length} hop${path.length === 1 ? "" : "s"}`)];
    path.forEach((hop, index) => {
      const symbol = asString(hop.symbol) ?? "(unknown)";
      const file = shortenPath(asString(hop.file) ?? "(unknown file)");
      const line = asNumber(hop.line);
      const nameMatch = nameMatchEdgeMarker(hop, theme);
      lines.push(treeLine(index + 1, `${symbol} ${line !== undefined ? `[${file}:${line}]` : `[${file}]`}${nameMatch}`));
    });
    return lines;
  }
  if (op === "trace_to") {
    const paths = asRecords(record.paths);
    const warning = depthWarning(record, theme, "max_depth_reached", "truncated_paths");
    const hubSummary = hubSummaryLine(record, theme);
    const totalPaths = asNumber(record.total_paths) ?? paths.length;
    const totalPathsIsLowerBound = asBoolean(record.total_paths_is_lower_bound) ?? false;
    const entryPoints = asNumber(record.entry_points_found) ?? 0;
    const sections = [
      joinNonEmpty([
        theme.fg("success", `${totalPathsIsLowerBound ? "at least " : ""}${totalPaths} path${totalPaths === 1 ? "" : "s"}`),
        theme.fg("muted", `${entryPoints} entry point${entryPoints === 1 ? "" : "s"}`),
        warning
      ])
    ];
    if (hubSummary)
      sections.push(hubSummary);
    if (paths.length === 0)
      sections.push(theme.fg("muted", "No entry paths found."));
    paths.forEach((path, index) => {
      const lines: string[] = [];
      renderTracePath(path, index, lines, theme);
      sections.push(lines.join("\n"));
    });
    return sections;
  }
  if (op === "impact") {
    const callers = asRecords(record.callers);
    const warning = depthWarning(record, theme);
    const hubSummary = hubSummaryLine(record, theme);
    const hiddenTests = asNumber(record.hidden_test_callers) ?? 0;
    const totalAffected = (asNumber(record.total_affected) ?? callers.length) - hiddenTests;
    const callbackNote = callbackReferenceCountSuffix(record);
    const siteKind = callbackNote ? "site" : "call site";
    const affectedFiles = asNumber(record.affected_files) ?? 0;
    const sections = [
      joinNonEmpty([
        theme.fg("warning", `${totalAffected} affected ${siteKind}${totalAffected === 1 ? "" : "s"}${callbackNote}`),
        theme.fg("muted", `${affectedFiles} file${affectedFiles === 1 ? "" : "s"}`),
        warning
      ])
    ];
    const incompleteReason = asString(record.incomplete_reason);
    if (incompleteReason)
      sections.unshift(theme.fg("warning", incompleteReason));
    const testFilterNote = asString(record.test_filter_note);
    if (testFilterNote)
      sections.unshift(theme.fg("warning", testFilterNote));
    if (hubSummary)
      sections.push(hubSummary);
    if (callers.length === 0)
      sections.push(theme.fg("muted", "No impacted callers found."));
    callers.forEach((caller) => {
      const file = shortenPath(asString(caller.caller_file) ?? "(unknown file)");
      const symbol = asString(caller.caller_symbol) ?? "(unknown)";
      const line = asNumber(caller.line) ?? 0;
      const entry = caller.is_entry_point === true ? ` ${theme.fg("warning", "[entry]")}` : "";
      const nameMatch = nameMatchEdgeMarker(caller, theme);
      const reference = caller.relation === "callback_reference" ? asString(record.callback_reference_label) ?? "" : "";
      const expression = asString(caller.call_expression);
      const params = Array.isArray(caller.parameters) ? caller.parameters.map((param) => asString(param) ?? "?").join(", ") : "";
      sections.push([
        `${theme.fg("accent", file)}:${line}`,
        `  ↳ ${symbol}${entry}${nameMatch}${reference}`,
        expression ? `  ${theme.fg("muted", expression)}` : undefined,
        params ? `  ${theme.fg("muted", `params: ${params}`)}` : undefined
      ].filter(Boolean).join("\n"));
    });
    if (hiddenTests > 0)
      sections.push(theme.fg("muted", `${hiddenTests} callers in tests hidden — includeTests: true shows them`));
    return sections;
  }
  const hops = asRecords(record.hops);
  const sections = [
    joinNonEmpty([
      theme.fg("success", `${hops.length} hop${hops.length === 1 ? "" : "s"}`),
      asBoolean(record.depth_limited) ? theme.fg("warning", "(depth limited)") : undefined
    ])
  ];
  if (hops.length === 0)
    sections.push(theme.fg("muted", "No data-flow hops found."));
  hops.forEach((hop, index) => {
    const file = shortenPath(asString(hop.file) ?? "(unknown file)");
    const symbol = asString(hop.symbol) ?? "(unknown)";
    const variable = asString(hop.variable) ?? "(unknown)";
    const line = asNumber(hop.line) ?? 0;
    const approximate = hop.approximate === true ? ` ${theme.fg("warning", "[approx]")}` : "";
    const nameMatch = nameMatchEdgeMarker(hop, theme);
    sections.push(treeLine(index, `${variable} ${theme.fg("muted", `${asString(hop.flow_type) ?? "flow"}`)} ${symbol} [${file}:${line}]${approximate}${nameMatch}`));
  });
  return sections;
}

function buildNavigateSections(args: unknown, payload: unknown, theme: Theme): string[] {
  const safeArgs = asRecordOrEmpty(args);
  const operation = asString(safeArgs.op);
  if (!operation) return [theme.fg("muted", "No navigation result.")];
  return formatCallgraphSections(operation, payload, theme, {
    includeUnresolved: safeArgs.includeUnresolved === true,
  });
}

function renderNavigateCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const operation = asString(safeArgs.op);
  const path = asString(safeArgs.path);
  const symbol = asString(safeArgs.symbol);
  const toSymbol = asString(safeArgs.toSymbol);
  const summary = [
    operation ? theme.fg("accent", operation) : undefined,
    path ? accentPath(theme, path) : undefined,
    symbol ? theme.fg("toolOutput", symbol) : undefined,
    toSymbol ? theme.fg("toolOutput", `→ ${toSymbol}`) : undefined,
  ]
    .filter(Boolean)
    .join(" ");
  return renderToolCall("callgraph", summary, theme, context);
}

function renderNavigateResult(
  result: ToolResult,
  args: unknown,
  theme: Theme,
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "navigate failed", theme, context);
  const sections = buildNavigateSections(args, result.details, theme);
  const operation = asString(asRecordOrEmpty(args).op) ?? "callgraph";
  return collapsibleResult({
    summary: sections[0] ?? `${operation} completed`,
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

export const callgraphRow: Row = { renderCall: renderNavigateCall, renderResult: (result, options, theme, context) => renderNavigateResult(result, context.args, theme, context, options) };
