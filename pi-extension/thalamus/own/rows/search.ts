import { asNumber, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, fallbackResult, groupByFile, renderErrorResult, renderSections, renderToolCall, shortenPath, terminal } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

const FILESYSTEM_SCAN_STATUS = "answered by a filesystem scan";

function semanticHonestyNote(response: Record<string, unknown>, theme: Theme): string | undefined {
  const notes: string[] = [];
  if (response.more_available === true) notes.push("more results available");
  if (response.engine_capped === true) notes.push("enumeration capped");
  if (response.fully_degraded === true) notes.push(FILESYSTEM_SCAN_STATUS);
  if (response.complete === false) notes.push("partial/incomplete");
  return notes.length > 0 ? theme.fg("warning", `Search status: ${notes.join("; ")}.`) : undefined;
}

const GENERATION_CHANGED_DISCLOSURE = "index changed - order re-derived";

function semanticStatusColor(status: string): "success" | "muted" | "warning" {
  if (status === "ready") return "success";
  return status === "off" ? "muted" : "warning";
}

function buildSemanticSections(args: unknown, payload: unknown, theme: Theme): string[] {
  const safeArgs = asRecordOrEmpty(args);
  const query = asString(safeArgs.query);
  const pattern = asString(safeArgs.pattern);
  const topK = asNumber(safeArgs.topK) ?? 10;
  const response = asRecord(payload);
  if (!response) return [theme.fg("muted", "No search result.")];

  const status = asString(response.status) ?? "unknown";
  const semanticStatus = asString(response.semantic_status) ?? status;
  const interpretedAs = asString(response.interpreted_as) ?? "unknown";
  const queryKind = asString(response.query_kind);
  const responseText = asString(response.text);
  const hasGenerationDisclosure =
    responseText === GENERATION_CHANGED_DISCLOSURE ||
    responseText?.startsWith(`${GENERATION_CHANGED_DISCLOSURE}\n`) === true;
  const backendText = hasGenerationDisclosure
    ? responseText?.slice(GENERATION_CHANGED_DISCLOSURE.length + 1)
    : responseText;
  const sections = [
    ...(hasGenerationDisclosure ? [theme.fg("warning", GENERATION_CHANGED_DISCLOSURE)] : []),
    `${theme.fg(semanticStatusColor(semanticStatus), `semantic: ${semanticStatus}`)} ${theme.fg("muted", `mode=${interpretedAs}${queryKind ? ` kind=${queryKind}` : ""}${query !== undefined ? ` query=${JSON.stringify(query)}` : ""}${pattern !== undefined ? ` pattern=${JSON.stringify(pattern)}` : ""} topK=${topK}`)}`,
  ];

  const warnings = Array.isArray(response.warnings)
    ? response.warnings.filter((warning): warning is string => typeof warning === "string")
    : [];
  if (warnings.length > 0) {
    sections.push(warnings.map((warning) => theme.fg("warning", `⚠ ${terminal(warning)}`)).join("\n"));
  }

  const honestyNote = semanticHonestyNote(response, theme);
  if (honestyNote) sections.push(honestyNote);

  // An identifier searched in another project is answered by an exact sweep
  // whose coverage (complete, or stopped at its time limit) the agent text
  // ends with; the human view shows the same sentence.
  const sweepCoverage = asString(asRecord(response.exact_sweep)?.coverage);

  const results = asRecords(response.results);
  if (status !== "ready" && results.length === 0) {
    sections.push(backendText ?? theme.fg("muted", "Semantic index is not ready."));
    return sections;
  }

  if (results.length === 0) {
    sections.push(theme.fg("muted", "No matches found."));
    if (sweepCoverage) sections.push(theme.fg("muted", sweepCoverage));
    return sections;
  }

  const grouped = groupByFile(results, (result) => asString(result.file));
  for (const [file, fileResults] of grouped.entries()) {
    const lines = [theme.fg("accent", shortenPath(file))];
    fileResults.forEach((result) => {
      if (asString(result.kind) === "GrepLine") {
        const line = asNumber(result.line);
        const column = asNumber(result.column);
        const lineText = asString(result.line_text) ?? "";
        const location =
          line !== undefined ? `${line}${column !== undefined ? `:${column}` : ""}` : "?";
        // Sweep lines say whether they hold the identifier itself or only a
        // spelling variant of it; plain regex and literal lines carry no
        // `exact` field and get no marker.
        const marker =
          result.exact === true
            ? ` ${theme.fg("muted", "[exact]")}`
            : result.exact === false
              ? ` ${theme.fg("muted", `[variant: ${asString(result.match_text) ?? "?"}]`)}`
              : "";
        lines.push(`  ↳ ${theme.fg("muted", `line ${location}`)}${marker} ${lineText}`);
        return;
      }

      const score = asNumber(result.score);
      const source = asString(result.source);
      const kind = asString(result.kind) ?? "symbol";
      const location = asString(result.location);
      if (source === "lexical") {
        lines.push(
          `  ↳ ${theme.fg("muted", `[lexical match${score !== undefined ? ` — score ${score.toFixed(3)}` : ""}]`)}`,
        );
        const snippet = asString(result.snippet);
        if (snippet) {
          lines.push(...snippet.split("\n").map((line) => `     ${line}`));
        }
        return;
      }
      if (kind === "file_summary" || location === "[file summary]") {
        const summary = asString(result.snippet) ?? asString(result.name) ?? "(no summary)";
        lines.push(
          `  ↳ ${summary} ${theme.fg("muted", `[file summary${score !== undefined ? ` score ${score.toFixed(3)}` : ""}]`)}`,
        );
        return;
      }
      const startLine = asNumber(result.start_line);
      const endLine = asNumber(result.end_line);
      const range =
        startLine !== undefined
          ? `${startLine}${endLine && endLine !== startLine ? `-${endLine}` : ""}`
          : "?";
      const name = asString(result.name) ?? "(unknown)";
      lines.push(
        `  ↳ ${name} ${theme.fg("muted", `[${kind}] lines ${range}${score !== undefined ? ` score ${score.toFixed(3)}` : ""}`)}`,
      );
      const snippet = asString(result.snippet);
      if (snippet) {
        lines.push(...snippet.split("\n").map((line) => `     ${line}`));
      }
    });
    sections.push(lines.join("\n"));
  }
  if (sweepCoverage) sections.push(theme.fg("muted", sweepCoverage));

  return sections;
}

function renderSemanticCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const query = asString(safeArgs.query);
  const pattern = asString(safeArgs.pattern);
  return renderToolCall(
    "search",
    theme.fg("toolOutput", query ?? (pattern ? `pattern ${pattern}` : "")),
    theme,
    context,
  );
}

function renderSemanticResult(
  result: ToolResult,
  args: unknown,
  theme: Theme,
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "search failed", theme, context);
  const sections = buildSemanticSections(args, result.details, theme);
  return collapsibleResult({
    summary: sections[0] ?? "search completed",
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

export const searchRow: Row = { renderCall: renderSemanticCall, renderResult: (result, options, theme, context) => renderSemanticResult(result, context.args, theme, context, options) };
