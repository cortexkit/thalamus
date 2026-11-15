// Fork answers (llm-runner `fork_answer`): a side question asked against a head's last
// served model request, answered in an empty child session of the head, so the head's
// history, events and usage never change.
//
// The fork's request must be the head's last request byte for byte, followed by the
// fork's own questions and answers. Only then does the provider read the head's request
// from its prompt cache instead of paying for it again. So the plugin records a digest of
// every head request it hands to OpenCode (`servedDigest`). For a fork it rebuilds that
// request from the head's stored rows and the module's answer to the head's step, checks
// the rebuild against the recorded digest, and only then appends the fork's messages. A
// rebuild that differs by a single byte is refused (`fork_base_unavailable`) rather than
// sent: the contract never allows near-identical bytes.
import { createHash } from "node:crypto";
import type { ModelRef, SessionContext, StoredRow } from "./host.ts";
import type { Message } from "./render.ts";
import { restoreRow } from "./restore.ts";

// The module's refusal when the head's request can't be rebuilt exactly.
export const FORK_BASE_UNAVAILABLE = "fork_base_unavailable";

// The parts of a model request the plugin hands to OpenCode and that decide its bytes:
// the system text, the messages, the tools, the model (with its variant) and the request
// options (generation settings and provider options).
export type Served = Pick<SessionContext, "system" | "messages" | "tools" | "model" | "options">;

// SHA-256, as lowercase hex, over the JSON text of a request's `system`, `messages`,
// `tools`, `model` and `options`, exactly as the hook hands them to OpenCode. The text
// keeps every object's own key order, never a sorted one: OpenCode serializes these
// objects in that order, so a rebuild whose keys come out in another order would send
// other bytes, and must not match.
export function servedDigest(request: Served): string {
  const text = JSON.stringify({
    system: request.system,
    messages: request.messages,
    tools: request.tools,
    model: request.model,
    options: request.options,
  });
  return createHash("sha256").update(text).digest("hex");
}

// The parts `servedDigest` covers, each hashed alone, so a rebuild that doesn't match can
// say which part differs: the module logs it, and a fork that is refused for it says why.
export const SERVED_PARTS = ["system", "messages", "tools", "model", "options"] as const;
export function servedParts(request: Served): Record<string, string> {
  return Object.fromEntries(SERVED_PARTS.map((part) => [
    part,
    createHash("sha256").update(JSON.stringify(request[part]) ?? "").digest("hex"),
  ]));
}

// The parts of `rebuilt` whose hash differs from the one recorded in `recorded`.
export function differingParts(rebuilt: Served, recorded: unknown): string[] {
  const own = servedParts(rebuilt);
  const kept = (recorded ?? {}) as Record<string, unknown>;
  return SERVED_PARTS.filter((part) => kept[part] !== own[part]);
}

// What the plugin records about a head's served request, beside its digest, so a fork
// can rebuild it: the newest stored message the request carried, and the compaction
// marker the request was built from (null for a session without one).
export type ServedPlace = { newest: string | null; marker: string | null };

// The model messages OpenCode builds for the head's stored rows from its newest
// compaction marker on. The head's request carried these messages as OpenCode handed
// them, so each row is rebuilt with OpenCode's own member order (`"handed"`), which is
// not the order restore.ts writes for a row kept below the marker. The marker row itself
// is OpenCode's summary of what came before, which it sends as a user message carrying
// the marker's id. A row this misses only makes the rebuild differ from the recorded
// digest, which refuses the fork: it never sends other bytes.
export function rebuildFromMarker(rows: readonly StoredRow[], model: ModelRef): Message[] {
  return rows.flatMap((row): Message[] => {
    if (row.type === "compaction") {
      const summary = (row as { summary?: unknown }).summary;
      return typeof summary === "string" && summary !== ""
        ? [{ id: row.id, role: "user", content: [{ type: "text", text: summary }] } as Message]
        : [];
    }
    return restoreRow(row, model, undefined, "handed");
  });
}

// The head's stored rows a served request was built from, in order: the rows from its
// compaction marker (when it had one) up to and including the newest message it carried.
// Null when they are gone: the head's newest marker is no longer the one the request was
// built from, or the newest message is no longer stored (a revert or a prune).
export function servedRows(rows: readonly StoredRow[], place: ServedPlace): StoredRow[] | null {
  if (place.marker !== null && (rows[0]?.type !== "compaction" || rows[0]?.id !== place.marker)) return null;
  if (place.newest === null) return [...rows];
  const at = rows.findIndex((row) => row.id === place.newest);
  return at < 0 ? null : rows.slice(0, at + 1);
}

// The fork's own messages: from the child session's request messages, the ones built
// from the rows the module lists for the fork's branch (`kept`, its earlier questions and
// answers) and the new question. A message OpenCode builds without an id (a tool result)
// goes with the message before it.
export function branchMessages(messages: readonly Message[], kept: ReadonlySet<string>): Message[] {
  let keep = false;
  return messages.filter((message) => {
    if (typeof message.id === "string" && message.id) keep = kept.has(message.id);
    return keep;
  });
}
