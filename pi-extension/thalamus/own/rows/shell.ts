import { Spacer, Text } from "@earendil-works/pi-tui";
import { asNumber, asRecord, asRecords, asString, collapsibleResult, collectTextContent, fallbackResult, renderErrorResult, renderToolCall, reuseContainer, terminal } from "./shared.ts";
import type { Row } from "./shared.ts";

export const shellRow: Row = {
  renderCall(args, theme, context) {
    const values = asRecord(args);
    const command = typeof values?.command === "string" ? values.command : undefined;
    const short = command && command.length > 60 ? `${command.slice(0, 57)}...` : command;
    return renderToolCall("bash", theme.fg("accent", asString(values?.description) ?? (short ? terminal(short) : "...")), theme, context);
  },
  renderResult(result, options, theme, context) {
    const details = asRecord(result.details);
    if (!details) return fallbackResult(result, options, theme, context);
    if (context.isError) return renderErrorResult(result, "bash failed", theme, context);

    const exit = asNumber(details.exit_code);
    const duration = asNumber(details.duration_ms);
    const output = collectTextContent(result);
    const full = reuseContainer(context.lastComponent);
    full.clear();
    const spacer = () => full.addChild(new Spacer(1));
    const line = (text: string) => full.addChild(new Text(text, 1, 0));
    spacer();
    if (output) { line(output); spacer(); }
    if (exit !== undefined) line(theme.fg(exit === 0 ? (details.remote_result_warning ? "warning" : "success") : "error", `exit ${exit}`));

    const completions = asRecords(details.bg_completions);
    if (completions.length) spacer();
    for (const done of completions) {
      const task = asString(done.task_id);
      const status = asString(done.status);
      if (!task || !status) continue;
      const command = asString(done.command) || "unknown command";
      const code = asNumber(done.exit_code);
      const tone = status === "completed" && code === 0 && !done.remote_result_warning ? "success" : "warning";
      line(theme.fg(tone, `Background task ${task} completed (${code === undefined ? status : `exit ${code}`}): ${command.slice(0, 60)}${command.length > 60 ? "..." : ""}`));
    }
    if (duration !== undefined) { spacer(); line(theme.fg("muted", `${duration}ms`)); }
    if (details.truncated === true) { spacer(); line(theme.fg("warning", "(output truncated)")); }
    const summary = `${exit === undefined ? "completed" : `exit ${exit}`}: ${output.split("\n", 1)[0] || "(no output)"}`;
    return collapsibleResult({ summary, full, expanded: options.expanded, context });
  },
};
