// Rebuilding model messages from stored OpenCode 2 rows.
//
// Once a compaction marker is written, OpenCode builds a request only from the rows at
// and after its newest marker. The messages a view keeps below that marker are rebuilt
// here from the rows the module reads back from OpenCode, in the same representation
// OpenCode's own conversion (`to-llm-message.ts`) gives them, so a request is the same
// bytes whether a row was built by OpenCode or restored here. OpenCode 2.3.0 changed how
// that conversion cuts a failed or interrupted reply ([`Conversion`]); both forms are
// kept, because rows a view already sent must keep their bytes. The conversion follows
// Magic Context's standalone OpenCode 2 plugin (`fold/restore.ts`), which pins it against
// requests the host rendered for the same rows.
//
// A row is the message as OpenCode's HTTP API serves it: `{ id, type, ...fields }`.
import { fileURLToPath } from "node:url";
import type { AssistantItem, FileAttachment, MediaAsset, ModelRef, StoredRow, ToolResultValue } from "./host.ts";
import { hostMediaAsset } from "./host-media.ts";
import { RENDER_EPOCH_CUT_REPLIES } from "./render.ts";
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
// The provider state a rebuilt part sends back, keyed by provider.
type ProviderMetadata = Extract<Part, { type: "text" }>["providerMetadata"];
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
    throw Object.assign(new Error(`plan_stale: an attachment (${mediaType}) kept below the compaction marker could not be rebuilt: ${reason}`), { code: "plan_stale", mediaUnavailable: true });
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
      // OpenCode 2.2.3 also put the attachment's source on the part as `metadata`, which
      // no provider adapter reads; 2.3.0 dropped it.
      return [{ type: "text", text: `\n\n${lines.join("\n")}` }];
    }
    if (!IMAGE_MIMES.has(file.mime) && file.mime !== "application/pdf") return [];
    const located: Part[] = location ? [{ type: "text", text: `Attached file: ${location}` }] : [];
    const asset = media.asset(file.data, file.mime);
    if (typeof asset === "string") {
      media.unavailable({ name: file.name, mediaType: file.mime, reason: asset });
      return [...located, { type: "text", text: unavailableAttachmentNote(file.name, file.mime) }];
    }
    // The same keys, in the same order, as OpenCode's own rendering of a stored attachment.
    // (2.2.3 added the description as `metadata`, which no provider adapter reads.)
    return [...located, { type: "media", media: asset, filename: file.name }];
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
 * Which of OpenCode's conversions a restored assistant row follows. They differ only for
 * a reply that failed (`error` other than `aborted`) or was cut off (no `finish`):
 *
 * - `"2.2.3"` keeps every part of such a reply except its reasoning, and sends its
 *   provider state not at all. (OpenCode 2.2.3 itself sent that reasoning back as plain
 *   text; this form leaves it out, see `restoreRow`.)
 * - `"2.3.0"` keeps a failed reply only up to its last local call that ran, drops calls
 *   that never ran (an input error stays, so the model can reissue the call), drops
 *   reasoning no output followed, and doesn't send back the provider state of the
 *   reply's last part. It also sends an effort-only model switch as OpenCode's effort
 *   marker, which rows restored in 2.2.3's form never carried.
 *
 * A row standing in for one OpenCode hands the hook now (`"handed"`) follows the
 * running OpenCode, 2.3.0. A row kept below a marker follows the conversion its view was
 * first served under ([`conversionFor`]).
 */
export type Conversion = "2.2.3" | "2.3.0";

/** The conversion rows kept below a marker follow under a view's render epoch. */
export function conversionFor(epoch: number): Conversion {
  return epoch >= RENDER_EPOCH_CUT_REPLIES ? "2.3.0" : "2.2.3";
}

/**
 * The model messages OpenCode would build for stored `row` in a request to `model`
 * (`{ providerID, id }`). Depends only on the row, the model, `order` and `conversion`,
 * so the same row always gives the same messages.
 */
export function restoreRow(
  row: StoredRow,
  model: ModelRef,
  media: Media = hostMedia,
  order: ResultOrder = "restored",
  conversion: Conversion = "2.2.3",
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
  // OpenCode sends an effort change within one model as an effort marker. Rows kept below
  // a marker under OpenCode 2.2.3's form never carried it, and keep it that way.
  if (row.type === "model-switched") return conversion === "2.3.0" ? effortMarker(row, model) : [];
  if (row.type !== "assistant") return [];
  // Provider state (signatures, item ids) is sent back only to the model that wrote it.
  const sameProvider = row.model?.providerID === model.providerID;
  const sameModel = sameProvider && row.model?.id === model.id;
  const reuse = sameModel && row.error === undefined;
  const providerMetadata = (state: NativeState | undefined) => (state === undefined ? undefined : { [model.providerID]: state });
  if (conversion === "2.3.0") return restoreAssistant(row, sameProvider, sameModel, providerMetadata, order, make);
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
      // OpenCode 2.2.3 sent the reasoning of a failed or interrupted reply back as plain
      // text. That puts the model's reasoning into the prompt as ordinary text, which
      // Anthropic refuses as reasoning extraction (copying model output back in, against
      // its terms; repeated, it can get the signed-in account suspended), so it is left
      // out instead, whatever the view's epoch. Such a reply's reasoning has no
      // signature that could be sent back, so leaving it out is the only form that stays
      // reasoning. Reasoning takes no part number, so numbering is unchanged.
      if (row.error !== undefined || reasoningInterrupted) continue;
      if (part.text !== "" || (reuse && native !== undefined)) {
        content.push({ type: "reasoning", text: part.text, providerMetadata: reuse ? providerMetadata(native) : undefined });
      }
      continue;
    }
    if (part.type !== "tool") continue;
    const state: ToolStateFields = part.state ?? {};
    const completed = state.status === "completed" || state.status === "error";
    const toolReuse = reuse || (sameModel && part.executed === true && completed);
    content.push(toolCall(part, state, toolReuse ? providerMetadata(native) : undefined));
    const result = toolResult(part, state, (part.executed === true ? sameProvider : reuse) ? providerMetadata(native) : undefined, order);
    if (result === undefined) continue;
    // A provider-executed result stays in the assistant message; any other goes in its
    // own `tool` message after it.
    if (part.executed === true) content.push(result);
    else results.push({ role: "tool", content: [result] });
  }
  return [...(content.length ? [make("assistant", content)] : []), ...results];
}

type AssistantRow = Extract<StoredRow, { type: "assistant" }>;

// OpenCode's reasoning efforts (packages/ai `ReasoningEfforts`); a variant named by none of
// them isn't an effort change.
const EFFORT_VARIANTS = new Set(["none", "minimal", "low", "medium", "high", "xhigh", "max"]);

// A variant's effort: none for the default variant, `undefined` when it names no effort.
function variantEffort(variant: string | undefined): { effort: string | undefined } | undefined {
  if (variant === undefined || variant === "default") return { effort: undefined };
  return EFFORT_VARIANTS.has(variant) ? { effort: variant } : undefined;
}

// A model switch row as `modelSwitched` in `to-llm-message.ts` sends it: an effort marker
// when only the effort changed, within the request's own model, and nothing otherwise.
function effortMarker(row: Extract<StoredRow, { type: "model-switched" }>, model: ModelRef): Message[] {
  const previous = row.previous;
  if (previous === undefined) return [];
  const same = (ref: { providerID: string; id: string }) => ref.providerID === model.providerID && ref.id === model.id;
  if (!same(row.model) || !same(previous)) return [];
  const to = variantEffort(row.model.variant);
  const from = variantEffort(previous.variant);
  if (to === undefined || from === undefined) return [];
  return [{ role: "system", content: [{ type: "effort", effort: to.effort, previous: from.effort }] } as Message];
}

// A local call counts as run once OpenCode recorded it running; a session moved from
// OpenCode 1 never recorded that, so a completed call counts too (2.3.0 `ranTool`).
function ranTool(part: AssistantItem): boolean {
  return part.type === "tool" && (part.time?.ran !== undefined || part.state?.status === "completed");
}

// An assistant row as OpenCode 2.3.0's `assistant()` in `to-llm-message.ts` builds it.
function restoreAssistant(
  row: AssistantRow,
  sameProvider: boolean,
  sameModel: boolean,
  providerMetadata: (state: NativeState | undefined) => ProviderMetadata,
  order: ResultOrder,
  make: (role: Message["role"], content: Part[]) => Message,
): Message[] {
  const all = row.content ?? [];
  // A failed stream is retried from the local calls that ran and everything before them.
  const kept =
    row.error === undefined || row.error.type === "aborted"
      ? all
      : all.slice(0, all.findLastIndex((part) => part.type === "tool" && part.executed !== true && ranTool(part)) + 1);
  // A reply cut off by a stop, a crash or a failure may end mid-part: its last part's
  // provider state isn't sent back, reasoning goes only where output followed it, and
  // calls it cut off before they ran are dropped, except input errors.
  const cut = row.error !== undefined || row.finish === undefined;
  const tail = cut ? all.at(-1) : undefined;
  const items = cut
    ? kept.filter((part) => {
        if (part.type !== "tool" || ranTool(part)) return true;
        const error = (part.state as ToolStateFields | undefined)?.error as { type?: unknown } | undefined;
        return part.state?.status === "error" && typeof error?.type === "string" && error.type.startsWith("tool.input");
      })
    : kept;
  const content: Part[] = [];
  const results: Message[] = [];
  items.forEach((part, index) => {
    if (part.type === "text") {
      if (cut ? part.text.trim() === "" : part.text === "") return;
      content.push({ type: "text", text: part.text, providerMetadata: sameModel && part !== tail ? providerMetadata(part.native) : undefined });
      return;
    }
    if (part.type === "reasoning") {
      const output = items.slice(index + 1).some((after) => after.type === "tool" || (after.type === "text" && after.text.trim() !== ""));
      if (cut && !output) return;
      const metadata = sameModel ? providerMetadata(part.native) : undefined;
      if (part.text !== "" || (metadata !== undefined && Object.keys(metadata).length > 0)) {
        content.push(sameModel ? { type: "reasoning", text: part.text, providerMetadata: metadata } : { type: "reasoning", text: part.text });
      }
      return;
    }
    if (part.type !== "tool") return;
    const state: ToolStateFields = part.state ?? {};
    content.push(toolCall(part, state, sameModel ? providerMetadata(part.native) : undefined));
    if (part.executed === true) {
      // A hosted call's result is provider-format data, not proof of generation, so it
      // goes back to any model of the same provider.
      const result = toolResult(part, state, sameProvider ? providerMetadata(part.native) : undefined, order);
      if (result !== undefined) content.push(result);
      return;
    }
    const result = toolResult(part, state, sameModel ? providerMetadata(part.native) : undefined, order);
    if (result !== undefined) results.push({ role: "tool", content: [result] });
  });
  return [...(content.length ? [make("assistant", content)] : []), ...results];
}

function toolCall(part: ToolItem, state: ToolStateFields, providerMetadata: ProviderMetadata): Part {
  let input = state.input;
  if (state.status === "streaming" && typeof input === "string") {
    try {
      input = JSON.parse(input);
    } catch {
      // An unfinished tool input stays text, as OpenCode keeps it.
    }
  }
  return { type: "tool-call", id: part.id, name: part.name, input, providerExecuted: part.executed, providerMetadata };
}

// A finished call's result, `undefined` for a call that hasn't finished.
function toolResult(part: ToolItem, state: ToolStateFields, providerMetadata: ProviderMetadata, order: ResultOrder): ResultPart | undefined {
  if (state.status !== "completed" && state.status !== "error") return undefined;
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
  return order === "handed"
    ? { type: "tool-result", id: part.id, name: part.name, result: value, providerExecuted: part.executed, providerMetadata }
    : { type: "tool-result", id: part.id, name: part.name, providerExecuted: part.executed, providerMetadata, result: value };
}
