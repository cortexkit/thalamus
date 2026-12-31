// The messages that stay in the chat after a compaction, as text.
//
// OpenCode sends the model two texts of a compaction: `summary`, which it also draws in the
// chat, and `metadata.recent`, which it doesn't draw. It normally builds the second one from
// `metadata.keepID` at each load. Our summary is long and full of marks for the model, so it
// goes into `recent`, and then these messages have to stand there behind it. The form is
// OpenCode's own (`SessionRecentText.messageToText`, the same in 2.6.7 and 2.7.0).
import type { StoredRow } from "../host.ts";

const TOOL_OUTPUT_CHARS = 1_250;

function short(value: string): string {
  if (value.length <= TOOL_OUTPUT_CHARS) return value;
  const chars = Array.from(value);
  return chars.length <= TOOL_OUTPUT_CHARS ? value : `${chars.slice(0, TOOL_OUTPUT_CHARS).join("")}\n[truncated]`;
}

const attached = (mime: string, name?: string | null) => `[Attached ${mime}${name == null ? "" : `: ${name}`}]`;

function textOf(row: StoredRow): string {
  switch (row.type) {
    case "user": {
      const skills = (row.skills ?? []).flatMap((skill) => (skill.text === undefined ? [] : [`[Skill activated: ${skill.name}]\n${skill.text}`]));
      const files = (row.files ?? []).map((file) => attached(file.mime, file.name ?? (file.source.type === "uri" ? file.source.uri : "inline attachment")));
      return [...skills, `[User]: ${row.text}`, ...files].join("\n");
    }
    case "location-switched":
      return `[User]: The working directory has been changed to ${row.location.directory}.`;
    case "assistant":
      return row.content.flatMap((part) => {
        if (part.type === "text") return [`[Assistant]: ${part.text}`];
        if (part.type === "reasoning") return [];
        const { state } = part;
        const call = `[Assistant tool call]: ${part.name}(${typeof state.input === "string" ? state.input : JSON.stringify(state.input)})`;
        if (state.status === "completed") {
          const output = state.content.map((item) => (item.type === "text" ? item.text : attached(item.mime, item.name))).join("\n");
          return [call, `[Tool result]: ${short(output)}`];
        }
        return state.status === "error" ? [call, `[Tool error]: ${state.error.message}`] : [call];
      }).join("\n");
    case "synthetic":
      return `[Synthetic context]: ${row.text}`;
    case "skill":
      return `[Skill activated: ${row.name}]\n${row.text}`;
    case "shell":
      return row.metadata?.background === true ? "" : `[Shell]: ${row.command}\n${short(row.output?.output ?? "")}`;
    default:
      return "";
  }
}

export const recentText = (rows: readonly StoredRow[]) => rows.map(textOf).filter(Boolean).join("\n\n");
