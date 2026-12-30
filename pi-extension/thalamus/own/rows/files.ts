import { Spacer, Text } from "@earendil-works/pi-tui";
import { accentPath, asNumber, asRecord, asRecords, asString, collapsibleResult, fallbackResult, numberedDiffsExceedCollapseLimit, renderCollapsedSummary, renderErrorResult, renderToolCall, reuseContainer, reuseText, shortenPath } from "./shared.ts";
import type { Result, Row, Theme } from "./shared.ts";

type Target = { path: string; moves: string[] };

// Read the hashline headers and moves, without interpreting the actual changes.
function patchSections(patch: string): Target[] | undefined {
  if (!patch.trim()) return;
  const sections: Target[] = [];
  const rows = patch.split("\n");
  for (const [index, line] of rows.entries()) {
    const trimmed = line.trim();
    if (line === "" && index === rows.length - 1) continue;
    if (trimmed === "*** Begin Patch" || trimmed === "*** End Patch") continue;
    if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
      const inner = trimmed.slice(1, -1);
      const hash = inner.lastIndexOf("#");
      if (hash <= 0) return;
      sections.push({ path: inner.slice(0, hash), moves: [] });
      continue;
    }
    const active = sections.at(-1);
    const directive = /^(PUT|CUT|REM|MV)(?:\p{White_Space}|$)/u.exec(line)?.[1];
    if (directive && active) {
      if (directive === "MV") {
        const argument = line.slice(2).trim();
        const quote = argument[0];
        const quoted = quote === '"' || quote === "'";
        if (quoted ? !argument.endsWith(quote) : /\p{White_Space}/u.test(argument)) return;
        const destination = quoted ? argument.slice(1, -1) : argument;
        if (!destination || /["']/.test(destination)) return;
        active.moves.push(destination);
      }
      continue;
    }
    if (trimmed === "" && !active) continue;
    if (!active || !line.startsWith("+")) return;
  }
  return sections.length ? sections : undefined;
}

function moved(from: string | undefined, to: string): string {
  return from ? `${shortenPath(from)} → ${shortenPath(to)}` : shortenPath(to);
}

function patchLabel(patch: string, theme: Theme): string | undefined {
  // The lastly streamed line may still be incomplete.
  const sections = patchSections(patch) ?? patchSections(patch.slice(0, patch.lastIndexOf("\n") + 1));
  if (!sections) return;
  const first = sections[0];
  const destination = first.moves.at(-1);
  const others = new Set(sections.flatMap((section) => [section.path, ...section.moves]));
  others.delete(first.path);
  if (destination) others.delete(destination);
  return theme.fg("accent", moved(destination ? first.path : undefined, destination ?? first.path))
    + (others.size ? theme.fg("muted", ` and ${others.size} more`) : "");
}

function fileCall(name: "read" | "write" | "edit"): NonNullable<Row["renderCall"]> {
  return (args, theme, context) => {
    const record = asRecord(args);
    const path = asString(record?.path);
    const patch = name === "edit" ? asString(record?.patch) : undefined;
    return renderToolCall(name, (patch && patchLabel(patch, theme)) || accentPath(theme, path), theme, context);
  };
}

type DiffFile = { path: string; from?: string; diff?: string; adds: number; deletes: number };

function fileHeading(file: DiffFile, theme: Theme) {
  return theme.fg("accent", moved(file.from, file.path)) + theme.fg("muted", ` (+${file.adds}/-${file.deletes})`);
}

export function diffText(diff: string, theme: Theme): string {
  return diff.split("\n").map((line) => theme.fg(
    line.startsWith("+") ? "toolDiffAdded" : line.startsWith("-") ? "toolDiffRemoved" : "toolDiffContext", line,
  )).join("\n");
}

const renderMutation: Result = (result, options, theme, context) => {
  const details = asRecord(result.details);
  if (!details) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "edit failed", theme, context);
  const plain = (value: string) => {
    const text = reuseText(context.lastComponent);
    text.setText(`\n${value}`);
    return text;
  };
  if (details.rolledBack === true) return plain(theme.fg("warning", "Edit rolled back; no changes were written."));

  const diff = asString(details.diff);
  const counts = `+${asNumber(details.additions) ?? 0}/-${asNumber(details.deletions) ?? 0}`;
  const partial = asString(details.partialSummary);
  const partialSummary = partial ? `${partial} (${counts})` : undefined;
  const files = asRecords(details.files).flatMap((record): DiffFile[] => {
    const path = asString(record.path);
    return !path ? [] : [{ path, from: asString(record.sourcePath), diff: asString(record.diff), adds: asNumber(record.additions) ?? 0, deletes: asNumber(record.deletions) ?? 0 }];
  });
  if (!diff || details.diffPreviewOmitted === true) {
    const edits = asNumber(details.editsApplied) ?? 0;
    const replacements = asNumber(details.replacements) ?? 0;
    const countDetail = edits > 1 ? `, ${edits} edits` : replacements > 1 ? `, ${replacements} replacements` : "";
    const summary = partialSummary || theme.fg("success", `${counts}${countDetail}`);
    const suffix = details.truncated === true ? "(diff truncated)" : details.noOp === true ? "(no net change)" : "";
    const top = summary + (suffix ? ` ${theme.fg("muted", suffix)}` : "");
    const notice = details.diffPreviewOmitted === true ? theme.fg("muted", "Diff preview omitted: exceeds the response budget.") : "";
    const lines = [top];
    if (notice) lines.push(notice);
    if (options.expanded) for (const file of files) if (file.from) lines.push(fileHeading(file, theme));
    return collapsibleResult({ summary: notice ? `${top} ${notice}` : top, full: plain(lines.join("\n")), expanded: options.expanded, context });
  }

  const rawPath = asString(asRecord(context.args)?.path);
  const first = files[0];
  const label = rawPath ? shortenPath(rawPath) : first ? moved(first.from, first.path) + (files.length > 1 ? ` and ${files.length - 1} more` : "") : "";
  const summary = partialSummary || `edited${label ? ` ${label}` : ""} (${counts})`;
  if (!options.expanded && numberedDiffsExceedCollapseLimit(files.length > 1 ? files : [{ diff }], 1)) {
    return renderCollapsedSummary(summary, context);
  }

  const full = reuseContainer(context.lastComponent);
  full.clear();
  full.addChild(new Spacer(1));
  if (partialSummary) full.addChild(new Text(partialSummary, 0, 0));
  if (files.length > 1) {
    for (const file of files) {
      full.addChild(new Text(fileHeading(file, theme), 1, 0));
      if (file.diff !== undefined) full.addChild(new Text(diffText(file.diff, theme), 1, 0));
    }
  } else {
    full.addChild(new Text(diffText(diff, theme), 1, 0));
  }
  return collapsibleResult({ summary, full, expanded: options.expanded, context });
};

export const readRow: Row = { renderCall: fileCall("read") };
export const writeRow: Row = { renderCall: fileCall("write"), renderResult: renderMutation };
export const editRow: Row = { renderCall: fileCall("edit"), renderResult: renderMutation };
