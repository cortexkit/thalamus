// Which parts of Pi journal entries take a tag number, for entries the module hasn't seen
// yet. The rules are the compaction contract's (`cortexkit-role-compaction`, whose
// CONTRACT.md names them by id, such as T1).
//
// This mirrors the module's mapping of Pi entries to contract entries (`neutral/pi.rs`),
// restricted to what numbering needs. Both are tested against
// test/vectors/neutral-numbering-pi.json; change them together. A part's id is its
// content block's index, or a tool call's own id. A part takes a number when the model
// sees it as text or as a tool call:
//
// - text not stored empty, in a user or assistant message, an extension message
//   (`custom_message`), a branch summary, or a shell run Pi sends to the model;
// - tool calls; the result Pi stores in its own `toolResult` entry belongs to the call.
//
// Images and thinking never take a number. Entries that aren't messages (model changes,
// compactions, labels) hold nothing.
import type { SessionEntry } from "../host.ts";

const textIds = (content: unknown): string[] => {
  if (typeof content === "string") return content.length > 0 ? ["0"] : [];
  if (!Array.isArray(content)) return [];
  return content.flatMap((block: { type?: unknown; text?: unknown; id?: unknown } | null | undefined, index: number) => {
    if (block?.type === "text") return typeof block.text === "string" && block.text.length > 0 ? [String(index)] : [];
    if (block?.type === "toolCall") return [typeof block.id === "string" ? block.id : String(index)];
    return [];
  });
};

function numberedIds(entry: SessionEntry | undefined): string[] {
  if (entry?.type === "custom_message") return textIds(entry.content);
  if (entry?.type === "branch_summary") return typeof entry.summary === "string" && entry.summary.length > 0 ? ["0"] : [];
  if (entry?.type !== "message") return [];
  // A stored message entry always holds a message; an entry without one numbers nothing.
  const message = entry.message ?? ({} as Partial<typeof entry.message>);
  switch (message.role) {
    case "user":
    case "assistant":
      return textIds((message as { content?: unknown }).content);
    // Pi sends a shell run as one text block, unless the person ran it with `!!`, which
    // Pi stores with `excludeFromContext` and never sends.
    case "bashExecution":
      return (message as { excludeFromContext?: boolean }).excludeFromContext === true ? [] : ["0"];
    default:
      return [];
  }
}

// Number `entries` continuing after `last`, the highest number already given (the
// render plan's `last_tag`). Returns a map from entry id to a map from part id to its
// number.
export function numberAfter(last: number, entries: readonly SessionEntry[]) {
  let next = last;
  const numbers = new Map<string, Map<string, number>>();
  for (const entry of entries) {
    const ids = numberedIds(entry);
    if (ids.length) numbers.set(entry.id, new Map(ids.map((id) => [id, ++next])));
  }
  return numbers;
}
