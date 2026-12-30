import { accentPath, asNumber, asRecord, asRecordOrEmpty, asRecords, asString, collapsibleResult, fallbackResult, formatTimestamp, renderErrorResult, renderSections, renderToolCall, shortenPath, terminal } from "./shared.ts";
import type { Context, Options, Row, Theme, ToolResult } from "./shared.ts";

function buildSafetySections(args: unknown, payload: unknown, theme: Theme): string[] {
  const safeArgs = asRecordOrEmpty(args);
  const op = asString(safeArgs.op);
  const path = asString(safeArgs.path);
  const name = asString(safeArgs.name);
  const response = asRecord(payload);
  if (!response) return [theme.fg("muted", "No safety result.")];

  if (op === "undo") {
    if (response.operation === true) {
      return [
        `${theme.fg("success", "restored operation")} ${theme.fg("accent", asString(response.op_id) ?? "(operation)")}`,
        `${theme.fg("muted", "files")} ${asNumber(response.restored_count) ?? asRecords(response.restored).length}`,
      ];
    }
    return [
      `${theme.fg("success", "restored")} ${theme.fg("accent", shortenPath(asString(response.path) ?? path ?? "(file)"))}`,
      `${theme.fg("muted", "backup")} ${asString(response.backup_id) ?? "—"}`,
    ];
  }

  if (op === "history") {
    const entries = asRecords(response.entries);
    const sections = [theme.fg("accent", shortenPath(asString(response.file) ?? path ?? "(file)"))];
    if (entries.length === 0) {
      sections.push(theme.fg("muted", "No history entries."));
      return sections;
    }
    sections.push(
      entries
        .map((entry, index) => {
          const backupId = asString(entry.backup_id) ?? `entry-${index + 1}`;
          const timestamp = formatTimestamp(entry.timestamp) ?? "unknown time";
          const description = asString(entry.description) ?? "";
          return `${index + 1}. ${backupId} ${theme.fg("muted", timestamp)}${description ? `\n   ${description}` : ""}`;
        })
        .join("\n"),
    );
    return sections;
  }

  if (op === "checkpoint") {
    const skipped = asRecords(response.skipped);
    return [
      `${theme.fg("success", "checkpoint created")} ${theme.fg("accent", asString(response.name) ?? name ?? "(checkpoint)")}`,
      `${theme.fg("muted", "files")} ${asNumber(response.file_count) ?? 0}`,
      skipped.length > 0
        ? `${theme.fg("warning", "skipped")}\n${skipped.map((entry) => `  ↳ ${shortenPath(asString(entry.file) ?? "(file)")}: ${asString(entry.error) ?? "unknown error"}`).join("\n")}`
        : theme.fg("muted", "No skipped files."),
      asString(response.durability),
    ].filter((section): section is string => Boolean(section));
  }

  if (op === "restore") {
    const saved = asString(response.pre_restore_checkpoint);
    return [
      `${theme.fg("success", "checkpoint restored")} ${theme.fg("accent", asString(response.name) ?? name ?? "(checkpoint)")}`,
      `${theme.fg("muted", "files")} ${asNumber(response.file_count) ?? 0}`,
      asString(response.durability),
      saved ? `the content before the restore is saved as checkpoint '${saved}'` : undefined,
    ].filter((section): section is string => Boolean(section));
  }

  if (op === "list") {
    if (Array.isArray(response.paths) && typeof response.text === "string") {
      return terminal(response.text).split("\n");
    }
    const checkpoints = asRecords(response.checkpoints);
    const sections = [
      theme.fg("accent", `${checkpoints.length} checkpoint${checkpoints.length === 1 ? "" : "s"}`),
    ];
    if (checkpoints.length === 0) {
      sections.push(theme.fg("muted", "No checkpoints saved."));
      const durability = asString(response.durability);
      if (durability) sections.push(theme.fg("muted", durability));
      return sections;
    }
    sections.push(
      checkpoints
        .map((checkpoint, index) => {
          const name = asString(checkpoint.name) ?? `checkpoint-${index + 1}`;
          const count = asNumber(checkpoint.file_count) ?? 0;
          const created = formatTimestamp(checkpoint.created_at) ?? "unknown time";
          return `${index + 1}. ${name} ${theme.fg("muted", `${count} file${count === 1 ? "" : "s"} · ${created}`)}`;
        })
        .join("\n"),
    );
    const durability = asString(response.durability);
    if (durability) sections.push(theme.fg("muted", durability));
    return sections;
  }

  if (op === "purge") {
    const prunedCheckpoints = asRecords(response.checkpoints_pruned);
    const pruned = prunedCheckpoints
      .map((entry) => asString(entry.name))
      .filter((name): name is string => Boolean(name));
    const dropped = Array.isArray(response.checkpoints_dropped)
      ? response.checkpoints_dropped.filter((name): name is string => typeof name === "string")
      : [];
    const failures = asRecords(response.failures);
    const complete = response.complete === true && failures.length === 0;
    const undoEntriesRemoved = asNumber(response.undo_entries_removed) ?? 0;
    const removed =
      undoEntriesRemoved > 0 ||
      (asNumber(response.undo_stacks_removed) ?? 0) > 0 ||
      prunedCheckpoints.some((entry) => (asNumber(entry.files_removed) ?? 0) > 0) ||
      dropped.length > 0;
    let prefix = "";
    if (removed) {
      prefix = complete
        ? "This cannot be undone: the copies are gone from the undo history on this computer. "
        : "This cannot be undone. ";
    }
    return [
      `${theme.fg(complete ? "success" : "warning", "purged")} ${theme.fg("accent", shortenPath(asString(response.path) ?? path ?? "(path)"))}${complete ? "" : " (incomplete)"}`,
      `${theme.fg("muted", "undo backups removed")} ${undoEntriesRemoved}`,
      pruned.length > 0 ? `${theme.fg("muted", "checkpoints pruned")} ${pruned.join(", ")}` : "",
      dropped.length > 0 ? `${theme.fg("muted", "checkpoints dropped")} ${dropped.map(terminal).join(", ")}` : "",
      failures.length > 0
        ? `${theme.fg("warning", "not removed")}\n${failures.map((entry) => `  ↳ ${asString(entry.target) ?? "(unknown)"}: ${asString(entry.error) ?? "unknown error"}`).join("\n")}`
        : "",
      theme.fg(
        "warning",
        `${prefix}An earlier move, archive or backup of this chat may still hold one. If the file held a secret, change that secret.`,
      ),
    ].filter((section) => section.length > 0);
  }

  const knownDetails = [path, name].filter((value): value is string => Boolean(value));
  return [theme.fg("muted", "Safety result available."), ...knownDetails];
}

function renderSafetyCall(args: unknown, theme: Theme, context: Context) {
  const safeArgs = asRecordOrEmpty(args);
  const op = asString(safeArgs.op);
  const target = asString(safeArgs.path) ?? asString(safeArgs.name);
  const summary = [
    op ? theme.fg("accent", op) : undefined,
    target ? accentPath(theme, target) : undefined,
  ]
    .filter(Boolean)
    .join(" ");
  return renderToolCall("safety", summary, theme, context);
}

function renderSafetyResult(
  result: ToolResult,
  args: unknown,
  theme: Theme,
  context: Context,
  options: Options,
) {
  if (!asRecord(result.details)) return fallbackResult(result, options, theme, context);
  if (context.isError) return renderErrorResult(result, "safety failed", theme, context);
  const sections = buildSafetySections(args, result.details, theme);
  const op = asString(asRecordOrEmpty(args).op) ?? "safety";
  return collapsibleResult({
    summary: `${op}: ${sections[0] ?? "completed"}`,
    full: renderSections(sections, context),
    expanded: options.expanded,
    context,
  });
}

export const safetyRow: Row = { renderCall: renderSafetyCall, renderResult: (result, options, theme, context) => renderSafetyResult(result, context.args, theme, context, options) };
