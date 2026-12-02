// The serving model's media limits on a model request.
//
// The module states the limits it knows for the session's model on every full answer
// and on each run's surface (`MediaLimits`). A request under every limit goes out as it
// is and asks nothing. A request over a limit lists its images for the module (the step
// answer's `media_*` members). The module either applies a new compaction view, and the
// request is rendered again under it, or names the images that go out as a short note
// instead, oldest first. It never names an image in a person's message the model hasn't
// answered yet, unless that image can't be sent at all.
//
// The OpenCode 2 plugin does the same with OpenCode's message shapes
// (`opencode2-plugin/thalamus/media.ts`); the two keep the same rules.
//
// The measure is what this extension can see without the model provider: images are
// counted as the request carries them, their size is the base64 text sent, and the rest
// of the request is counted by its message text, without the system text and tools Pi
// adds, so it is a lower bound. A limit the measure can't show is caught by the
// provider's own refusal, which the module rides on and, at a second refusal, ends the
// run with. Pi sends images only, never documents.
import type { AgentMessage } from "../host.ts";
import type { EntryOf } from "../host.ts";
import { servedEntry } from "./step.ts";
import type { EntryReader } from "./step.ts";

export type MediaKind = "image" | "document";

// The serving model's limits (`StepAnswer.media_limits`), each member omitted when it is
// unknown. `count` limits the media items of `kinds` (both when absent) in one request;
// `long_edge_above` lowers the longest image side allowed once a request holds more than
// `above` items; `request_bytes` limits the whole request; `image_bytes`,
// `image_long_edge_px` and `image_formats` limit each image on its own.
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
// any image whose header could be read, measured only when a limit needs it;
// `item_over` says some image breaks a limit of its own.
export type MediaSummary = { key: string; images: number; media_bytes: number; other_bytes: number; edge: number; item_over: boolean };

// One image of a request, as the module's ask lists it: the entry it belongs to, where in
// that entry (`media:<k>`, the k-th image of the entry's own message, or
// `call:<id>/<k>`, the k-th item of that call's result), and its size as sent.
export type InventoryItem = { mid: string; part: string; wire_bytes: number };

// The module's answer to an ask (`runner::media_limits::Answer`).
export type MediaAnswer =
  | { media_outcome: "view"; view_version?: number }
  | { media_outcome: "nothing" }
  | { media_outcome: "replace"; media_replacements: { mid: string; part: string; reason: string; note: string }[] }
  | { media_outcome: "refused"; refused: string };

const needsEdges = (limits: MediaLimits) => limits.image_long_edge_px !== undefined || (limits.long_edge_above?.length ?? 0) > 0;
export const limitsKey = (limits: MediaLimits) => JSON.stringify(limits);

type Block = { type?: unknown; data?: unknown; mimeType?: unknown; text?: unknown; thinking?: unknown; arguments?: unknown };
const blocks = (message: AgentMessage): readonly Block[] => {
  const content = (message as { content?: unknown }).content;
  return Array.isArray(content) ? (content as Block[]) : [];
};
const isImage = (block: Block): block is Block & { data: string; mimeType: string } =>
  block?.type === "image" && typeof block.data === "string" && typeof block.mimeType === "string";

// Every image of `messages` in request order: the message, the block, its key within its
// entry, and the call whose result holds it, if any.
type Located = { message: number; block: number; key: string; call: string | undefined; data: string; mime: string };
function located(messages: readonly AgentMessage[]): Located[] {
  const out: Located[] = [];
  messages.forEach((message, index) => {
    const role = (message as { role?: unknown }).role;
    const call = role === "toolResult" ? (message as { toolCallId?: unknown }).toolCallId : undefined;
    let k = 0;
    blocks(message).forEach((block, blockIndex) => {
      if (!isImage(block)) return;
      if (typeof call === "string") out.push({ message: index, block: blockIndex, key: `call:${call}/${blockIndex}`, call, data: block.data, mime: block.mimeType });
      else out.push({ message: index, block: blockIndex, key: `media:${k}`, call: undefined, data: block.data, mime: block.mimeType });
      k++;
    });
  });
  return out;
}

// The text characters of a message other than its images: what the rest of the request
// costs at least.
function otherBytes(message: AgentMessage): number {
  const content = (message as { content?: unknown }).content;
  if (typeof content === "string") return content.length;
  let bytes = 0;
  for (const block of blocks(message)) {
    if (typeof block?.text === "string") bytes += block.text.length;
    else if (typeof block?.thinking === "string") bytes += block.thinking.length;
    else if (block?.type === "toolCall") bytes += JSON.stringify(block.arguments ?? null)?.length ?? 0;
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
  if (limits.image_formats && !limits.image_formats.some((format) => normalized(format) === normalized(item.mime))) return true;
  if (limits.image_bytes !== undefined && rawBytes(item.data) > limits.image_bytes) return true;
  const longest = limits.image_long_edge_px === undefined ? undefined : edge();
  return longest !== undefined && longest > limits.image_long_edge_px!;
}

// The measure of `messages` under `limits`.
export function measure(messages: readonly AgentMessage[], limits: MediaLimits): MediaSummary {
  const summary: MediaSummary = { key: limitsKey(limits), images: 0, media_bytes: 0, other_bytes: 0, edge: 0, item_over: false };
  const edges = needsEdges(limits);
  for (const message of messages) summary.other_bytes += otherBytes(message);
  for (const item of located(messages)) {
    summary.images++;
    summary.media_bytes += item.data.length;
    let edge: number | undefined;
    const measured = () => (edge ??= edges ? imageEdge(item.data) : undefined);
    if (edges) summary.edge = Math.max(summary.edge, measured() ?? 0);
    if (itemOver(limits, item, measured)) summary.item_over = true;
  }
  return summary;
}

// The measure of a request that is `kept`'s messages and then `appended`.
export function added(kept: MediaSummary, appended: MediaSummary): MediaSummary {
  return {
    key: kept.key,
    images: kept.images + appended.images,
    media_bytes: kept.media_bytes + appended.media_bytes,
    other_bytes: kept.other_bytes + appended.other_bytes,
    edge: Math.max(kept.edge, appended.edge),
    item_over: kept.item_over || appended.item_over,
  };
}

export const requestBytes = (summary: MediaSummary) => summary.media_bytes + summary.other_bytes;

// The limits a request measured as `summary` breaks, in the order the module's ask lists
// them.
export function overLimits(limits: MediaLimits, summary: MediaSummary): MediaOver[] {
  const over: MediaOver[] = [];
  const counted = !limits.count?.kinds || limits.count.kinds.includes("image") ? summary.images : 0;
  if (limits.count && counted > limits.count.max) over.push({ limit: "count", value: limits.count.max, actual: counted });
  const rules = (limits.long_edge_above ?? []).filter((rule) => summary.images > rule.above);
  if (rules.length > 0) {
    const px = Math.min(...rules.map((rule) => rule.px));
    if (summary.edge > px) over.push({ limit: "long_edge_above", value: px, actual: summary.edge });
  }
  const bytes = requestBytes(summary);
  if (limits.request_bytes !== undefined && bytes > limits.request_bytes) over.push({ limit: "request_bytes", value: limits.request_bytes, actual: bytes });
  return over;
}

// The images of Pi's active path, newest first for each image's bytes, with the entry
// each belongs to and where in it: a context handler gets copies of Pi's messages, so an
// image is tied to its entry by its bytes. A tool result's image belongs to the entry
// holding its call: the newest entry before the result whose message holds a call with
// its id.
function pathImages(manager: EntryReader): Map<string, { mid: string; part: string }[]> {
  const path: { id: string; entry: ReturnType<typeof servedEntry> }[] = [];
  const edits = new Map<string, EntryOf<"context_edit">>();
  const visited = new Set<string>();
  let id = manager.getLeafId();
  while (id !== null && id !== undefined && !visited.has(id)) {
    visited.add(id);
    const entry = manager.getEntry(id);
    if (!entry) break;
    // Walking back from the leaf, the first edit of a target met is the path's last.
    if (entry.type === "context_edit" && !edits.has(entry.targetId)) edits.set(entry.targetId, entry);
    path.push({ id: entry.id, entry: servedEntry(entry, edits.get(entry.id)) });
    id = entry.parentId;
  }
  path.reverse();
  const holders = new Map<string, string>();
  const found = new Map<string, { mid: string; part: string }[]>();
  const add = (data: string, mid: string, part: string) => {
    const list = found.get(data) ?? [];
    found.set(data, list);
    list.unshift({ mid, part });
  };
  for (const { id: entryId, entry } of path) {
    if (entry.type !== "message") continue;
    const message = entry.message as AgentMessage;
    const role = (message as { role?: unknown }).role;
    if (role === "toolResult") {
      const call = (message as { toolCallId?: unknown }).toolCallId;
      const owner = typeof call === "string" ? holders.get(call) : undefined;
      if (owner === undefined) continue;
      blocks(message).forEach((block, index) => { if (isImage(block)) add(block.data, owner, `call:${call}/${index}`); });
      continue;
    }
    let k = 0;
    for (const block of blocks(message)) {
      if (role === "assistant" && block?.type === "toolCall" && typeof (block as { id?: unknown }).id === "string") holders.set((block as { id: string }).id, entryId);
      if (isImage(block)) add(block.data, entryId, `media:${k++}`);
    }
  }
  return found;
}

// The request's images for the module's ask, in request order. Each is tied to its entry
// by its bytes, newest first, so an image Pi carries twice is matched occurrence for
// occurrence. An image no entry on the path holds is left out: the module couldn't find
// it either.
export function inventory(messages: readonly AgentMessage[], manager: EntryReader): InventoryItem[] {
  const found = pathImages(manager);
  const items = located(messages);
  const out: (InventoryItem | undefined)[] = [];
  for (let index = items.length - 1; index >= 0; index--) {
    const item = items[index]!;
    const where = found.get(item.data)?.shift();
    out[index] = where && where.part.startsWith(item.call === undefined ? "media:" : `call:${item.call}/`)
      ? { mid: where.mid, part: where.part, wire_bytes: item.data.length }
      : undefined;
  }
  return out.filter((item): item is InventoryItem => item !== undefined);
}

// `messages` with each image the module named going out as its note instead: the
// message holding it is copied, and everything else is shared. Images are tied to their
// entries as `inventory` ties them.
export function withNotes(messages: readonly AgentMessage[], manager: EntryReader,
  rows: readonly { mid: string; part: string; note: string }[]): AgentMessage[] {
  const notes = new Map(rows.map((row) => [`${row.mid}\u0000${row.part}`, row.note]));
  const found = pathImages(manager);
  const items = located(messages);
  const out = [...messages];
  let placed = 0;
  for (let index = items.length - 1; index >= 0; index--) {
    const item = items[index]!;
    const where = found.get(item.data)?.shift();
    const note = where === undefined ? undefined : notes.get(`${where.mid}\u0000${where.part}`);
    if (note === undefined) continue;
    const message = out[item.message]!;
    const content = [...blocks(message)];
    content[item.block] = { type: "text", text: note };
    out[item.message] = { ...message, content } as AgentMessage;
    placed++;
  }
  if (placed !== notes.size) throw Object.assign(new Error("media_note_unplaced: the module named an image this request doesn't hold"), { code: "media_note_unplaced" });
  return out;
}
