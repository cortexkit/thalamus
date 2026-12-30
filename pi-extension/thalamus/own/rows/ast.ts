import { asNumber, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, fallbackResult, formatValue, groupByFile, renderErrorResult, renderSections, renderToolCall, shortenPath, terminal } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

import { diffText } from "./files.ts";

function formatUnifiedDiffForPi(unifiedDiff: string): string {
  if (!unifiedDiff.trim()) return "";

  const entries: Array<{ prefix: "+" | "-" | " "; line: number; text: string }> = [];
  const hunkHeader = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/;
  let oldLine = 0;
  let newLine = 0;
  let oldEnd = 0;
  let newEnd = 0;

  for (const line of unifiedDiff.split("\n")) {
    const headerMatch = line.match(hunkHeader);
    if (headerMatch) {
      oldLine = Number(headerMatch[1]);
      newLine = Number(headerMatch[3]);
      oldEnd = oldLine + Number(headerMatch[2] ?? 1);
      newEnd = newLine + Number(headerMatch[4] ?? 1);
      continue;
    }

    // The hunk spans distinguish file headers from content that starts with -- or ++.
    if (oldLine >= oldEnd && newLine >= newEnd) continue;
    const prefix = line[0];
    switch (prefix) {
      case "+":
        entries.push({ prefix, line: newLine++, text: line.slice(1) });
        break;
      case "-":
        entries.push({ prefix, line: oldLine++, text: line.slice(1) });
        break;
      case " ":
        entries.push({ prefix, line: oldLine++, text: line.slice(1) });
        newLine++;
        break;
    }
  }

  if (entries.length === 0) return "";

  const width = String(entries.reduce((max, entry) => Math.max(max, entry.line), 1)).length;
  return terminal(
    entries
      .map((entry) => `${entry.prefix}${String(entry.line).padStart(width, " ")} ${entry.text}`)
      .join("\n"),
  );
}

function renderUnifiedDiff(diff: string, theme: Theme) {
  const numbered = formatUnifiedDiffForPi(diff);
  return numbered ? diffText(numbered, theme) : "";
}

// The provider can explain why a pattern returned no matches.
function appendHintSection(response: Record<string, unknown>, sections: string[], theme: Theme) {
  const hint = asString(response.hint);
  if (hint && hint.length > 0) {
    sections.push(theme.fg("warning", hint));
  }
}

function appendScopeSections(response: Record<string, unknown>, sections: string[], theme: Theme) {
  if (response.no_files_matched_scope === true) {
    sections.push(
      theme.fg("warning", "No files matched the scope (paths/globs resolved to zero files)"),
    );
  }
  const warningStrings = Array.isArray(response.scope_warnings)
    ? response.scope_warnings.flatMap((w) => asString(w) ?? []) : [];
  if (warningStrings.length > 0) {
    sections.push(
      `${theme.fg("muted", "Scope warnings:")}\n${warningStrings.map((w) => `  ${w}`).join("\n")}`,
    );
  }
}

function buildAstSearchSections(payload: unknown, theme: Theme): string[] {
  const response = asRecord(payload);
  if (!response) return [theme.fg("muted", "No AST search results.")];

  const matches = asRecords(response.matches);
  const totalMatches = asNumber(response.total_matches) ?? matches.length;
  const filesWithMatches =
    asNumber(response.files_with_matches) ??
    groupByFile(matches, (match) => asString(match.file)).size;
  const filesSearched = asNumber(response.files_searched);
  const gaps = asRecords(response.skipped_files).filter((entry) => typeof entry.code === "string");
  const gapLines = gaps.map(
    (gap) =>
      `  ${asString(gap.file) ?? "unknown file"}: ${asString(gap.reason) ?? "unknown reason"}`,
  );
  const header = [
    theme.fg("success", `${totalMatches} match${totalMatches === 1 ? "" : "es"}`),
    theme.fg("accent", `${filesWithMatches} file${filesWithMatches === 1 ? "" : "s"}`),
    filesSearched !== undefined ? theme.fg("muted", `${filesSearched} searched`) : undefined,
  ]
    .filter(Boolean)
    .join(" · ");

  const sections = [header];
  if (gaps.length > 0) {
    sections.push(
      `${theme.fg("warning", `Incomplete: skipped ${gaps.length} file(s)`)}\n${gapLines.join("\n")}`,
    );
  }

  if (matches.length === 0) {
    sections.push(theme.fg("muted", "No AST matches found."));
    appendScopeSections(response, sections, theme);
    appendHintSection(response, sections, theme);
    return sections;
  }

  const grouped = groupByFile(matches, (match) => asString(match.file));
  for (const [file, fileMatches] of grouped.entries()) {
    const lines = [theme.fg("accent", shortenPath(file))];
    fileMatches.forEach((match, index) => {
      const line = asNumber(match.line) ?? 0;
      const column = asNumber(match.column) ?? 0;
      const snippet = asString(match.text)?.trim() || "(empty match)";
      lines.push(`  ${index + 1}. ${theme.fg("muted", `${line}:${column}`)} ${snippet}`);

      const metaVars = asRecord(match.meta_variables);
      // A `$$$` capture's node list includes punctuation (`["1", ",", "2"]`);
      // show its source text instead when the engine supplied it, as the
      // native reply does.
      const captureText = asRecord(match.meta_variable_text);
      if (metaVars && Object.keys(metaVars).length > 0) {
        Object.entries(metaVars).forEach(([name, value]) => {
          const text = captureText?.[name];
          const shown = typeof text === "string" ? text : value;
          lines.push(`     ${theme.fg("muted", `${terminal(name)} =`)} ${formatValue(shown)}`);
        });
      }

      const context = asRecords(match.context);
      context.forEach((ctxLine) => {
        const ctxNumber = asNumber(ctxLine.line) ?? 0;
        const prefix = ctxLine.is_match === true ? theme.fg("accent", ">") : theme.fg("muted", "|");
        lines.push(`     ${prefix} ${ctxNumber}: ${asString(ctxLine.text) ?? ""}`);
      });
    });
    sections.push(lines.join("\n"));
  }

  return sections;
}

function buildAstReplaceSections(payload: unknown, theme: Theme): string[] {
  const response = asRecord(payload);
  if (!response) return [theme.fg("muted", "No AST replace results.")];

  const files = asRecords(response.files);
  const totalReplacements = asNumber(response.total_replacements) ?? 0;
  const totalFiles = asNumber(response.total_files) ?? files.length;
  const filesWithMatches = asNumber(response.files_with_matches);
  const dryRun = response.dry_run === true;
  const headerParts = [
    dryRun ? theme.fg("warning", "[dry run]") : theme.fg("success", "[applied]"),
    `${totalReplacements} replacement${totalReplacements === 1 ? "" : "s"}`,
    `${totalFiles} file${totalFiles === 1 ? "" : "s"}`,
    filesWithMatches !== undefined ? theme.fg("muted", `${filesWithMatches} matched`) : undefined,
  ];
  const sections = [headerParts.filter(Boolean).join(" ")];

  if (files.length === 0) {
    sections.push(theme.fg("muted", "No files changed."));
    appendScopeSections(response, sections, theme);
    appendHintSection(response, sections, theme);
    return sections;
  }

  files.forEach((fileResult) => {
    const file = shortenPath(asString(fileResult.file) ?? "(unknown file)");
    const replacements = asNumber(fileResult.replacements) ?? 0;
    const error = asString(fileResult.error);
    const diff = asString(fileResult.diff);
    const lines = [
      `${theme.fg("accent", file)} ${theme.fg("muted", `(${replacements} replacement${replacements === 1 ? "" : "s"})`)}`,
    ];

    if (error) {
      lines.push(theme.fg("error", error));
    } else if (diff) {
      const rendered = renderUnifiedDiff(diff, theme);
      lines.push(rendered || theme.fg("muted", "No diff available."));
    } else {
      const backupId = asString(fileResult.backup_id);
      lines.push(
        backupId
          ? `${theme.fg("success", "saved")} ${theme.fg("muted", backupId)}`
          : theme.fg("success", "saved"),
      );
    }

    sections.push(lines.join("\n"));
  });

  return sections;
}

function renderAstCall(
  toolName: "ast_search" | "ast_replace",
  args: unknown,
  theme: Theme,
  context: Context,
) {
  const safeArgs = asRecordOrEmpty(args);
  const lang = asString(safeArgs.lang);
  const pattern = asString(safeArgs.pattern);
  const rewrite = asString(safeArgs.rewrite);
  const summary = [
    lang ? theme.fg("accent", lang) : undefined,
    toolName === "ast_replace"
      ? pattern || rewrite
        ? theme.fg("toolOutput", `${pattern ?? ""} → ${rewrite ?? ""}`)
        : undefined
      : pattern
        ? theme.fg("toolOutput", pattern)
        : undefined,
  ]
    .filter(Boolean)
    .join(" ");
  return renderToolCall(
    toolName === "ast_replace" ? "ast replace" : "ast search",
    summary,
    theme,
    context,
  );
}

function renderAstResult(
  toolName: "ast_search" | "ast_replace",
  result: ToolResult,
  theme: Theme,
  context: Context,
  options: Options,
) {
  const payload = asRecord(result.details);
  if (!payload) return fallbackResult(result, options, theme, context);
  if (context.isError) {
    return renderErrorResult(result, `${toolName} failed`, theme, context);
  }

  const sections =
    toolName === "ast_replace"
      ? buildAstReplaceSections(payload, theme)
      : buildAstSearchSections(payload, theme);
  return collapsibleResult({
    summary: sections[0] ?? `${toolName} completed`,
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

function astRow(name: "ast_search" | "ast_replace"): Row {
  return { renderCall: (args, theme, context) => renderAstCall(name, args, theme, context), renderResult: (result, options, theme, context) => renderAstResult(name, result, theme, context, options) };
}

export const astSearchRow = astRow("ast_search");
export const astReplaceRow = astRow("ast_replace");
