// The serving model's media limits on a model request.
//
// The module states the limits it knows for the session's model on every full answer
// (`MediaLimits`). A request under every limit goes out as it is and asks nothing. A
// request over a limit lists its media for the module (`MediaAsk`). The module either
// applies a new compaction view, and the request is rendered again under it, or names the
// items that go out as a short note instead: a few wide images when they alone break a
// limit, otherwise the oldest items. It never names media in a person's message the model
// hasn't answered yet, unless that item can't be sent at all.
//
// What a request holds is measured once per message. A request joined from the session's
// kept one adds the measure of the messages it appends to the kept request's
// (`MediaSummary`), so an ordinary request costs only its new messages.
//
// The measure is what this plugin can see without the model provider: media are counted
// as the request carries them, their size is the base64 text sent, and the rest of the
// request is counted by its text, which is a lower bound. A limit the measure can't show
// is caught by the provider's own refusal, which the module rides on and, at a second
// refusal, ends the run with.
import type { Message } from "./render.ts";

export type MediaKind = "image" | "document";

// The serving model's limits (`Surface.media_limits`): what the model catalog states,
// each member omitted when it is unknown. `count` limits the media items of `kinds` (both
// when absent) in one request; `long_edge_above` lowers the longest image side allowed
// once a request holds more than `above` media items of any kind; `request_bytes` limits
// the whole request; `image_bytes`, `image_long_edge_px` and `image_formats` limit each
// image on its own.
export type MediaLimits = {
  count?: { max: number; kinds?: MediaKind[] };
  long_edge_above?: { above: number; px: number }[];
  request_bytes?: number;
  image_bytes?: number;
  image_long_edge_px?: number;
  image_formats?: string[];
};

// One limit a request breaks, with the limit's value and the request's measure.
export type MediaOver = { limit: "count" | "long_edge_above" | "request_bytes"; value: number; actual: number };

// A request's measure under one set of limits (`key`). `edge` is the longest side of
// any image whose header could be read, and is measured only when a limit needs it.
export type MediaSummary = {
  key: string;
  images: number;
  documents: number;
  media_bytes: number;
  other_bytes: number;
  edge: number;
  // Some item breaks a limit of its own: an image too large or in a format the model
  // doesn't take. Only the module can say what goes out instead.
  item_over: boolean;
};

// One media item of a request, as the module's ask lists it: `mid` the stored message
// it belongs to, `part` where in that message (`media:<k>`, the k-th media block of the
// message's own content, or `call:<id>/<k>`, the k-th item of that call's result), and
// `wire_bytes` its size as sent.
export type InventoryItem = { mid: string; part: string; wire_bytes: number };

// The module's answer to an ask (`runner::media_limits::Answer`).
export type MediaAnswer =
  | { media_outcome: "view"; view_version?: number }
  | { media_outcome: "nothing" }
  | { media_outcome: "replace"; media_replacements: { mid: string; part: string; reason: string; note: string }[] }
  | { media_outcome: "refused"; refused: string };

// Which limits need an image's sides measured.
const needsEdges = (limits: MediaLimits) => limits.image_long_edge_px !== undefined || (limits.long_edge_above?.length ?? 0) > 0;

export const limitsKey = (limits: MediaLimits) => JSON.stringify(limits);

// A media item's payload and type, from any form a request carries one: a `Media.Asset`
// with a base64 source, a restored attachment's payload that OpenCode turns into one
// after the hook (restore.ts `RestoredMedia`), or the payload on the item itself.
// Undefined for anything else, such as an item that points at a URL: nothing of it is
// in the request.
function payload(item: unknown): { data: string; mime: string } | undefined {
  if (item === null || typeof item !== "object") return undefined;
  const record = item as { type?: unknown; media?: string | { source?: { type?: unknown; data?: unknown; mediaType?: unknown } }; data?: unknown; mediaType?: unknown };
  if (record.type !== "media") return undefined;
  if (typeof record.media === "string") return typeof record.mediaType === "string" ? { data: record.media, mime: record.mediaType } : undefined;
  const source = record.media?.source;
  if (source?.type === "base64" && typeof source.data === "string" && typeof source.mediaType === "string") return { data: source.data, mime: source.mediaType };
  if (typeof record.data === "string" && typeof record.mediaType === "string") return { data: record.data, mime: record.mediaType };
  return undefined;
}

// The items of a tool result's content, as the result carries them: a finished result's
// list, or a failed one's. Undefined for a result that is only text.
function resultItems(part: { type?: unknown; result?: unknown }): readonly unknown[] | undefined {
  if (part.type !== "tool-result") return undefined;
  const result = part.result as { type?: unknown; value?: unknown } | undefined;
  if (result?.type === "content" && Array.isArray(result.value)) return result.value;
  if (result?.type === "error") {
    const content = (result.value as { content?: unknown } | undefined)?.content;
    if (Array.isArray(content)) return content;
  }
  return undefined;
}

// Every media item of `messages` in request order, with where it is: the message, the
// part, and for a tool result's item its position in the result. `owner` is the stored
// message a tool result's call belongs to, by call id: the assistant message that holds
// the call, which a `tool` message (which has no id) follows.
type Located = { message: number; part: number; item?: number; mid: string | undefined; key: string; data: string; mime: string };
function located(messages: readonly Message[], owners = new Map<string, string>()): Located[] {
  const out: Located[] = [];
  messages.forEach((message, index) => {
    if (typeof message.content === "string") return;
    const mid = typeof message.id === "string" ? message.id : undefined;
    let k = 0;
    message.content.forEach((part, partIndex) => {
      const record = part as { type?: unknown; id?: unknown; result?: unknown };
      if (record.type === "tool-call" && typeof record.id === "string" && mid !== undefined) owners.set(record.id, mid);
      const own = payload(part);
      if (own) {
        out.push({ message: index, part: partIndex, mid, key: `media:${k}`, ...own });
        k++;
        return;
      }
      const items = resultItems(record);
      if (!items || typeof record.id !== "string") return;
      const call = record.id;
      items.forEach((item, itemIndex) => {
        const found = payload(item);
        if (found) out.push({ message: index, part: partIndex, item: itemIndex, mid: owners.get(call), key: `call:${call}/${itemIndex}`, ...found });
      });
    });
  });
  return out;
}

// The text characters of a message other than its media: what the rest of the request
// costs at least.
function otherBytes(message: Message): number {
  if (typeof message.content === "string") return message.content.length;
  let bytes = 0;
  for (const part of message.content) {
    const record = part as { type?: unknown; text?: unknown; input?: unknown; result?: unknown };
    if (typeof record.text === "string") bytes += record.text.length;
    else if (record.type === "tool-call") bytes += JSON.stringify(record.input ?? null)?.length ?? 0;
    else if (record.type === "tool-result") {
      const result = record.result as { type?: unknown; value?: unknown } | undefined;
      if (typeof result?.value === "string") bytes += result.value.length;
      for (const item of resultItems(record) ?? []) {
        const text = (item as { text?: unknown } | null)?.text;
        if (typeof text === "string") bytes += text.length;
      }
    }
  }
  return bytes;
}

// The bytes a base64 text decodes to.
export function rawBytes(data: string): number {
  const padding = data.endsWith("==") ? 2 : data.endsWith("=") ? 1 : 0;
  return Math.max(0, Math.floor((data.length * 3) / 4) - padding);
}

// How much of a JPEG is decoded to find its size: its frame header follows any metadata
// blocks, which a photo's camera data can make large.
const JPEG_HEAD_CHARS = 349_528; // 256 KiB decoded
// The longest side of a PNG, GIF, WebP or JPEG image in pixels, read from its header, or
// undefined when the header isn't one of those or isn't within what is decoded.
export function imageEdge(data: string): number | undefined {
  const head = Buffer.from(data.slice(0, 64), "base64");
  if (head.length >= 24 && head.readUInt32BE(0) === 0x89504e47 && head.toString("latin1", 12, 16) === "IHDR") {
    return Math.max(head.readUInt32BE(16), head.readUInt32BE(20));
  }
  if (head.length >= 10 && head.toString("latin1", 0, 3) === "GIF") return Math.max(head.readUInt16LE(6), head.readUInt16LE(8));
  if (head.length >= 30 && head.toString("latin1", 0, 4) === "RIFF" && head.toString("latin1", 8, 12) === "WEBP") {
    const chunk = head.toString("latin1", 12, 16);
    if (chunk === "VP8X") return Math.max(1 + head.readUIntLE(24, 3), 1 + head.readUIntLE(27, 3));
    if (chunk === "VP8 " && head[23] === 0x9d && head[24] === 0x01 && head[25] === 0x2a) {
      return Math.max(head.readUInt16LE(26) & 0x3fff, head.readUInt16LE(28) & 0x3fff);
    }
    if (chunk === "VP8L" && head[20] === 0x2f) {
      const bits = head.readUInt32LE(21);
      return Math.max((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1);
    }
    return undefined;
  }
  if (head.length >= 2 && head[0] === 0xff && head[1] === 0xd8) return jpegEdge(Buffer.from(data.slice(0, JPEG_HEAD_CHARS), "base64"));
  return undefined;
}

// A JPEG's longest side from its first frame header (SOF0 to SOF15, except the markers
// that share that range: DHT, JPG and DAC).
function jpegEdge(bytes: Buffer): number | undefined {
  let at = 2;
  while (at + 9 <= bytes.length) {
    if (bytes[at] !== 0xff) return undefined;
    const marker = bytes[at + 1]!;
    if (marker === 0xff) { at++; continue; }
    if (marker === 0xd8 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) { at += 2; continue; }
    const length = bytes.readUInt16BE(at + 2);
    if (marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc) {
      // A frame header whose declared length runs past the decoded bytes is not read.
      if (length < 7 || at + 2 + length > bytes.length) return undefined;
      return Math.max(bytes.readUInt16BE(at + 5), bytes.readUInt16BE(at + 7));
    }
    at += 2 + length;
  }
  return undefined;
}

const normalized = (mime: string) => {
  const name = mime.toLowerCase().replace(/^image\//, "");
  return name === "jpg" ? "jpeg" : name;
};

// Whether an image breaks a limit of its own: a format the model doesn't take, more
// bytes than one image may have, or a longer side than any image may have.
function itemOver(limits: MediaLimits, item: { data: string; mime: string }, edge: () => number | undefined): boolean {
  if (!item.mime.startsWith("image/")) return false;
  if (limits.image_formats && !limits.image_formats.some((format) => normalized(format) === normalized(item.mime))) return true;
  if (limits.image_bytes !== undefined && rawBytes(item.data) > limits.image_bytes) return true;
  const longest = limits.image_long_edge_px === undefined ? undefined : edge();
  return longest !== undefined && longest > limits.image_long_edge_px!;
}

// The measure of `messages` under `limits`.
export function measure(messages: readonly Message[], limits: MediaLimits): MediaSummary {
  const summary: MediaSummary = { key: limitsKey(limits), images: 0, documents: 0, media_bytes: 0, other_bytes: 0, edge: 0, item_over: false };
  const edges = needsEdges(limits);
  for (const message of messages) summary.other_bytes += otherBytes(message);
  for (const item of located(messages)) {
    const image = item.mime.startsWith("image/");
    if (image) summary.images++;
    else summary.documents++;
    summary.media_bytes += item.data.length;
    let edge: number | undefined;
    const measured = () => (edge ??= image && edges ? imageEdge(item.data) : undefined);
    if (image && edges) summary.edge = Math.max(summary.edge, measured() ?? 0);
    if (itemOver(limits, item, measured)) summary.item_over = true;
  }
  return summary;
}

// The measure of a request that is `kept`'s messages and then `appended`.
export function added(kept: MediaSummary, appended: MediaSummary): MediaSummary {
  return {
    key: kept.key,
    images: kept.images + appended.images,
    documents: kept.documents + appended.documents,
    media_bytes: kept.media_bytes + appended.media_bytes,
    other_bytes: kept.other_bytes + appended.other_bytes,
    edge: Math.max(kept.edge, appended.edge),
    item_over: kept.item_over || appended.item_over,
  };
}

// The limits a request measured as `summary` breaks, with `head` the characters of its
// system text and tools, in the order the module's ask lists them.
export function overLimits(limits: MediaLimits, summary: MediaSummary, head: number): MediaOver[] {
  const over: MediaOver[] = [];
  const kinds = limits.count?.kinds;
  const counted = (!kinds || kinds.includes("image") ? summary.images : 0) + (!kinds || kinds.includes("document") ? summary.documents : 0);
  if (limits.count && counted > limits.count.max) over.push({ limit: "count", value: limits.count.max, actual: counted });
  // The thresholds count every media item, whatever kinds the count limit counts.
  const items = summary.images + summary.documents;
  const rules = (limits.long_edge_above ?? []).filter((rule) => items > rule.above);
  if (rules.length > 0) {
    const px = Math.min(...rules.map((rule) => rule.px));
    if (summary.edge > px) over.push({ limit: "long_edge_above", value: px, actual: summary.edge });
  }
  const bytes = requestBytes(summary, head);
  if (limits.request_bytes !== undefined && bytes > limits.request_bytes) over.push({ limit: "request_bytes", value: limits.request_bytes, actual: bytes });
  return over;
}

export const requestBytes = (summary: MediaSummary, head: number) => head + summary.media_bytes + summary.other_bytes;

// The request's media for the module's ask, in request order. An item whose stored
// message can't be told (a tool result whose call the request doesn't carry) is left
// out: the module couldn't find it either.
export function inventory(messages: readonly Message[]): InventoryItem[] {
  return located(messages).flatMap((item) => (item.mid === undefined ? [] : [{ mid: item.mid, part: item.key, wire_bytes: item.data.length }]));
}

// `messages` with each item the module named going out as its note instead: the
// message holding it, the part and the result are copied, and everything else is shared.
// A last-resort answer names only items the request holds, so an unplaced note throws
// (a module answering for another request would cause it). The notes a full answer
// carries (`media_notes`, kept from earlier last resorts) cover whatever this request
// still shows of them, so they pass `partial`, and a note for an item it doesn't hold is
// skipped.
export function withNotes(messages: readonly Message[], rows: readonly { mid: string; part: string; note: string }[], partial = false): Message[] {
  const notes = new Map(rows.map((row) => [`${row.mid}\u0000${row.part}`, row.note]));
  const out = [...messages];
  let placed = 0;
  for (const item of located(messages)) {
    const note = item.mid === undefined ? undefined : notes.get(`${item.mid}\u0000${item.key}`);
    if (note === undefined) continue;
    const message = out[item.message]!;
    const content = [...(message.content as Exclude<Message["content"], string>)];
    const text = { type: "text" as const, text: note };
    if (item.item === undefined) content[item.part] = text as (typeof content)[number];
    else {
      const part = content[item.part] as { result: { type: string; value: unknown } };
      const result = part.result.type === "error"
        ? { ...part.result, value: { ...(part.result.value as object), content: replaceAt((part.result.value as { content: unknown[] }).content, item.item, text) } }
        : { ...part.result, value: replaceAt(part.result.value as unknown[], item.item, text) };
      content[item.part] = { ...part, result } as unknown as (typeof content)[number];
    }
    out[item.message] = { ...message, content } as Message;
    placed++;
  }
  if (!partial && placed !== notes.size) throw Object.assign(new Error("media_note_unplaced: the module named an item this request doesn't hold"), { code: "media_note_unplaced" });
  return out;
}

const replaceAt = <T>(items: readonly T[], at: number, value: unknown): T[] => items.map((item, index) => (index === at ? (value as T) : item));
