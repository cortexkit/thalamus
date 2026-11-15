// Rebuilding model messages from stored OpenCode 2 rows.
//
// Once a compaction marker is written, OpenCode builds a request only from the rows at
// and after its newest marker. The messages a view keeps below that marker are rebuilt
// here from the rows the module reads back from OpenCode, in the same representation
// OpenCode's own conversion (`to-llm-message.ts`, 2.2.3) gives them, so a request is the
// same bytes whether a row was built by OpenCode or restored here. The conversion follows
// Magic Context's standalone OpenCode 2 plugin (`fold/restore.ts`), which pins it against
// requests the host rendered for the same rows.
//
// A row is the message as OpenCode's HTTP API serves it: `{ id, type, ...fields }`.
import { fileURLToPath } from "node:url";
import type { AssistantItem, FileAttachment, MediaAsset, ModelRef, StoredRow, ToolResultValue } from "./host.ts";
import { hostMediaAsset } from "./host-media.ts";
import type { Message, Part, ResultPart } from "./render.ts";

/** The text that stands in for an attachment no host media object could be built for. */
export function unavailableAttachmentNote(name: string | undefined, mediaType: string) {
  return `[Attachment ${name ? `"${name}" ` : ""}(${mediaType}) is not available in this restored history]`;
}

const IMAGE_MIMES = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

// A stored tool item's state, and the provider state an assistant item keeps.
type ToolItem = Extract<AssistantItem, { type: "tool" }>;
type ToolContent = NonNullable<Extract<ToolItem["state"], { status: "error" }>["content"]>[number];
type NativeState = NonNullable<AssistantItem["native"]>;
// The fields of a tool item's state this conversion reads. OpenCode always stores a
// state; an item without one reads as having none of them.
type ToolStateFields = { status?: string; input?: unknown; content?: readonly ToolContent[]; error?: unknown };
// A result's content items, which OpenCode passes on from the stored item as they are
// (`toolResult` in to-llm-message.ts). Its HTTP types let a stored file item's name be
// null, which its request types don't, so the stored items are asserted to fit.
type ResultContent = Extract<ToolResultValue, { type: "content" }>["value"];

// Where restored attachments get OpenCode's own `Media.Asset`, and who is told when none
// could be built (`reason` says why).
export type Media = {
  asset: (data: string, mediaType: string) => MediaAsset | string;
  unavailable: (info: { name: string | undefined; mediaType: string; reason: string }) => void;
};

// From OpenCode 2.0.15 a media part carries the host's own `Media.Asset` (host-media.ts).
// When none can be built, the request is refused and says why. A stand-in note would
// change what the model sees for a message it saw before, and the plugin's own check of
// each rebuilt message against its stored row refuses that note anyway, with a reason
// that names only a part position.
const hostMedia: Media = {
  asset: (data, mediaType) => hostMediaAsset(data, mediaType),
  unavailable: ({ mediaType, reason }) => {
    throw Object.assign(new Error(`plan_stale: an attachment (${mediaType}) kept below the compaction marker could not be rebuilt: ${reason}`), { code: "plan_stale" });
  },
};

function attachmentParts(files: readonly FileAttachment[], media: Media): Part[] {
  const seen = new Map<string, Set<string>>();
  return files.flatMap((file): Part[] => {
    // OpenCode sends an inline image repeated under the same mention once.
    if (IMAGE_MIMES.has(file.mime) && file.source?.type === "inline" && file.mention?.text) {
      const key = JSON.stringify([file.mime, file.name ?? null, file.description ?? null, file.mention.text]);
      const payloads = seen.get(key) ?? new Set<string>();
      if (payloads.has(file.data)) return [];
      payloads.add(file.data);
      seen.set(key, payloads);
    }
    const uri = file.source?.type === "uri" ? file.source.uri : undefined;
    const location = uri?.startsWith("file:") ? fileURLToPath(uri) : undefined;
    if (file.mime === "text/plain" || file.mime === "application/x-directory") {
      const directory = file.mime === "application/x-directory";
      const lines = [
        directory
          ? `Attached directory: ${location ?? file.name ?? uri ?? "directory"}`
          : `Attached file: ${file.name ?? uri ?? "inline attachment"}`,
        file.description === undefined ? undefined : `Description: ${file.description}`,
        directory && !file.data.length ? undefined : "",
        directory && !file.data.length ? undefined : Buffer.from(file.data, "base64").toString("utf8"),
      ].filter((line) => line !== undefined);
      return [{
        type: "text",
        text: `\n\n${lines.join("\n")}`,
        metadata: { attachment: { source: file.source, name: file.name, description: file.description } },
      }];
    }
    if (!IMAGE_MIMES.has(file.mime) && file.mime !== "application/pdf") return [];
    const metadata = file.description === undefined ? undefined : { description: file.description };
    const located: Part[] = location ? [{ type: "text", text: `Attached file: ${location}` }] : [];
    const asset = media.asset(file.data, file.mime);
    if (typeof asset === "string") {
      media.unavailable({ name: file.name, mediaType: file.mime, reason: asset });
      return [...located, { type: "text", text: unavailableAttachmentNote(file.name, file.mime) }];
    }
    // The same keys, in the same order, as OpenCode's own rendering of a stored attachment.
    return [...located, { type: "media", media: asset, filename: file.name, metadata }];
  });
}

/**
 * The order of a restored tool result's members. `JSON.stringify` writes members in the
 * order an object got them, and both the request a provider caches and a fork's digest
 * of its base are taken from that text, so the order is part of the bytes.
 *
 * - `"handed"` is OpenCode's own order for a tool result it hands the hook: `result`
 *   before `providerExecuted`. A stored row that stands in for a message OpenCode would
 *   hand the hook next needs this one: a fork adds the head's answer that way, as the
 *   head's own next request will carry it (index.ts `forkBase`).
 * - `"restored"` is the order this function has always written (`providerExecuted`
 *   before `result`). Rows kept below a compaction marker were sent in that order, and
 *   stay in it: changing their order would change bytes heads have already sent and
 *   make each of them rewrite its prompt cache.
 */
export type ResultOrder = "handed" | "restored";

/**
 * The model messages OpenCode would build for stored `row` in a request to `model`
 * (`{ providerID, id }`). Depends only on the row, the model and `order`, so the same
 * row always gives the same messages.
 */
export function restoreRow(
  row: StoredRow,
  model: ModelRef,
  media: Media = hostMedia,
  order: ResultOrder = "restored",
): Message[] {
  const make = (role: Message["role"], content: Part[], metadata: Message["metadata"] = row.metadata): Message => ({
    id: row.id,
    role,
    content,
    ...(metadata === undefined ? {} : { metadata }),
  });
  if (row.type === "user") {
    const content: Part[] = [
      ...(row.skills ?? []).flatMap((skill): Part[] => (skill.text === undefined ? [] : [{ type: "text", text: skill.text }])),
      ...(row.text ? [{ type: "text" as const, text: row.text }] : []),
      ...attachmentParts(row.files ?? [], media),
    ];
    return content.length
      ? [make("user", content, { ...(row.metadata ?? {}), ...(row.agents?.length ? { agents: row.agents } : {}) })]
      : [];
  }
  // OpenCode renders an instruction-update row as a bare system message, without the
  // row's id or metadata.
  if (row.type === "system") return [{ role: "system", content: [{ type: "text", text: row.text ?? "" }] }];
  if (row.type === "synthetic" || row.type === "skill") return [make("user", [{ type: "text", text: row.text ?? "" }])];
  if (row.type === "location-switched") {
    return [make("user", [{ type: "text", text: `The working directory has been changed to ${row.location.directory}.` }])];
  }
  if (row.type === "shell") {
    return row.metadata?.background === true
      ? []
      : [make("user", [{
          type: "text",
          text: `The following shell command was executed by the user:\n\nCommand:\n${row.command}\n\nOutput:\n${row.output?.output ?? ""}`,
        }])];
  }
  if (row.type !== "assistant") return [];
  // Provider state (signatures, item ids) is sent back only to the model that wrote it.
  const sameProvider = row.model?.providerID === model.providerID;
  const sameModel = sameProvider && row.model?.id === model.id;
  const reuse = sameModel && row.error === undefined;
  const providerMetadata = (state: NativeState | undefined) => (state === undefined ? undefined : { [model.providerID]: state });
  const reasoningInterrupted = (row.content ?? []).some(
    (part) => part.type === "reasoning" && part.time !== undefined && part.time.completed === undefined,
  );
  const content: Part[] = [];
  const results: Message[] = [];
  for (const part of row.content ?? []) {
    const native = part.native;
    if (part.type === "text") {
      if (part.text !== "") {
        content.push({ type: "text", text: part.text, providerMetadata: reuse ? providerMetadata(native) : undefined });
      }
      continue;
    }
    if (part.type === "reasoning") {
      if (part.text !== "" || (reuse && !reasoningInterrupted && native !== undefined)) {
        content.push({
          type: row.error === undefined && !reasoningInterrupted ? "reasoning" : "text",
          text: part.text,
          providerMetadata: reuse && !reasoningInterrupted ? providerMetadata(native) : undefined,
        });
      }
      continue;
    }
    if (part.type !== "tool") continue;
    const state: ToolStateFields = part.state ?? {};
    const completed = state.status === "completed" || state.status === "error";
    const toolReuse = reuse || (sameModel && part.executed === true && completed);
    let input = state.input;
    if (state.status === "streaming" && typeof input === "string") {
      try {
        input = JSON.parse(input);
      } catch {
        // An unfinished tool input stays text, as OpenCode keeps it.
      }
    }
    content.push({
      type: "tool-call",
      id: part.id,
      name: part.name,
      input,
      providerExecuted: part.executed,
      providerMetadata: toolReuse ? providerMetadata(native) : undefined,
    });
    if (!completed) continue;
    const toolContent: readonly ToolContent[] = state.content ?? [];
    const single = toolContent.length === 1 ? toolContent[0] : undefined;
    // A failed call's result in the form OpenCode's `ToolResultPart.make` gives it:
    // OpenCode passes `{error, content}` with `resultType: "error"`, which `make`
    // wraps as `{type: "error", value}`. OpenCode checks every message of a request
    // against its schema, so a result left unwrapped fails the whole request.
    const value: ResultPart["result"] =
      state.status === "error"
        ? { type: "error", value: { error: state.error, content: toolContent } }
        : single?.type === "text"
          ? { type: "text", value: single.text }
          : { type: "content", value: toolContent as ResultContent };
    const metadata = (part.executed === true ? sameProvider : reuse) ? providerMetadata(native) : undefined;
    const result: ResultPart =
      order === "handed"
        ? { type: "tool-result", id: part.id, name: part.name, result: value, providerExecuted: part.executed, providerMetadata: metadata }
        : { type: "tool-result", id: part.id, name: part.name, providerExecuted: part.executed, providerMetadata: metadata, result: value };
    // A provider-executed result stays in the assistant message; any other goes in its
    // own `tool` message after it.
    if (part.executed === true) content.push(result);
    else results.push({ role: "tool", content: [result] });
  }
  return [...(content.length ? [make("assistant", content)] : []), ...results];
}
