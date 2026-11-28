// Attachment payloads in OpenCode's own `Media.Asset` class.
//
// From OpenCode 2.0.15 a media part carries its bytes in a `Media.Asset` instance, and
// after the `context` hook OpenCode rebuilds every message with `Message.make`, whose
// schema checks `value instanceof Asset`. Rows restored below a compaction marker
// (restore.ts) are built by this plugin, not by OpenCode, so their attachments need an
// instance of OpenCode's own class. The plugin can't import it: a second copy of the
// package has a different `Asset`, which fails that check. Two ways to get one, in order:
// 1. The constructor of any `Media.Asset` OpenCode itself put in a request this process
//    saw: `new Asset({ source: { type: "base64", data, mediaType } })` is what OpenCode's
//    own `Media.base64(data, mediaType)` does when it renders a stored row.
// 2. OpenCode's schema, reached from a request message's class: the content union's
//    "media" member, its `media` field (`Media.AssetSchema`), and that field's decode
//    transformation, which is OpenCode's `new Asset(encoded)`. It depends on Effect
//    Schema internals, so every step is checked and any mismatch counts as unavailable.
// The first way works only once some request in this server process carried an image,
// so after a server restart the second is what rebuilds a restored row's images.
// Neither works from a message OpenCode copied to add its stored metadata: it hands the
// hook `{ ...message, metadata }`, a plain object, for every stored message that has
// metadata (every prompt the runner sent does), keeping only the message's parts. So the
// first request after a summary marker, which holds only the marker's summary and new
// prompts, may carry no message class at all; the classes are then learned from any
// other request this server process makes, any session's, and from the history OpenCode
// hands the `compaction` hook when it writes that marker.
// Follows Magic Context's standalone OpenCode 2 plugin (`fold/host-media.ts`).
import type { MediaAsset, RequestMessage } from "./host.ts";

// What `new Asset(encoded)` takes: a base64 payload and its media type.
type EncodedAsset = { source: { type: "base64"; data: string; mediaType: string } };
// OpenCode's `Media.Asset` class, learned from a request this process saw.
type AssetClass = new (encoded: EncodedAsset) => MediaAsset;
// Effect Schema's internals, reached through OpenCode's message class. OpenCode's types
// promise none of their shape, so every step below is checked before it is used.
type SchemaInternals = any;

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

function isClassInstance(value: unknown): value is Record<string, unknown> {
  if (!isRecord(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype !== Object.prototype && prototype !== null;
}

// What this server process has learned of OpenCode's classes. It lives on `globalThis`,
// not in this module, so it outlives a switch to another plugin version: the loader
// imports each version as a module of its own, and the classes belong to the OpenCode
// process, not to a version. Every version reads and extends the same record, so its
// shape never changes: `asset` is OpenCode's `Media.Asset` class or undefined, and
// `messages` the request message classes seen, each once.
type Learned = { asset: AssetClass | undefined; messages: SchemaInternals[] };
const LEARNED = Symbol.for("cortexkit.thalamus.opencode2.host-media.v1");
function learned(): Learned {
  const shared = globalThis as unknown as Record<symbol, Learned | undefined>;
  return (shared[LEARNED] ??= { asset: undefined, messages: [] });
}

// OpenCode 2.3 puts its system text in a message of its own class, whose content has no
// media member, ahead of the user and assistant messages; so the class that can decode
// media is found among the classes seen when it is needed, not taken from whichever
// message came first.
/** Learn OpenCode's message classes and, when present, its `Media.Asset` class from a request's messages. */
export function rememberHostMedia(messages: readonly RequestMessage[] | undefined) {
  const known = learned();
  // Every request of the process is offered here, so once a way to build an asset is
  // known, a request costs nothing more than this check.
  if (known.asset || known.messages.some((messageClass) => mediaMember(messageClass))) return;
  for (const message of messages ?? []) {
    // A copied message lost its class but kept OpenCode's own parts, so its media parts
    // still hold real `Media.Asset` instances.
    if (!isRecord(message)) continue;
    if (isClassInstance(message)) {
      const messageClass = Object.getPrototypeOf(message).constructor;
      if (!known.messages.includes(messageClass)) known.messages.push(messageClass);
    }
    if (known.asset) continue;
    if (!Array.isArray(message.content)) continue;
    for (const part of message.content as unknown[]) {
      if (!isRecord(part) || part.type !== "media") continue;
      if (isClassInstance(part.media) && isRecord(part.media.source)) {
        known.asset = Object.getPrototypeOf(part.media).constructor;
        break;
      }
    }
  }
}

/**
 * Wait, up to `ms`, until this process has learned something new about OpenCode's
 * classes; true when it did. Polls the shared record, which any plugin version in the
 * process extends, every quarter second. A restored image that couldn't be rebuilt waits
 * here, so the first request after a summary marker on a fresh server goes out as soon as
 * any other session's request teaches the classes.
 */
export async function untilHostMediaLearned(ms: number): Promise<boolean> {
  const known = learned();
  const before = { asset: known.asset, classes: known.messages.length };
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, Math.min(250, Math.max(0, deadline - Date.now()))));
    if (known.asset !== before.asset || known.messages.length !== before.classes) return true;
  }
  return false;
}

/** Forget what earlier requests taught this process (tests only). */
export function resetHostMediaForTests() {
  const known = learned();
  known.asset = undefined;
  known.messages.length = 0;
}

// The media member of a message class's content union, if its content has one.
function mediaMember(messageClass: SchemaInternals): SchemaInternals {
  const members: SchemaInternals = messageClass?.fields?.content?.value?.members;
  if (!Array.isArray(members)) return undefined;
  return members.find((member: SchemaInternals) => member?.fields?.type?.ast?.literal === "media");
}

function decodeThroughHostSchema(encoded: EncodedAsset): MediaAsset | string {
  const { messages } = learned();
  if (messages.length === 0) return "no host message class seen";
  const mediaPart: SchemaInternals = messages.map(mediaMember).find((member) => member);
  if (!mediaPart) return "no host message class seen has a media member";
  const encoding: SchemaInternals = mediaPart?.fields?.media?.ast?.encoding;
  const decode: SchemaInternals = Array.isArray(encoding) ? encoding[0]?.transformation?.decode : undefined;
  // The decode step is OpenCode's `new Asset(encoded)`. Effect's getter for it is called
  // two ways: OpenCode 2.2.3's takes the encoded value and returns the asset
  // (`transform`); older builds wrap both in an option and a result (`run`).
  let asset: SchemaInternals;
  if (typeof decode?.transform === "function") {
    asset = decode.transform.call(decode, encoded);
  } else if (typeof decode?.run === "function") {
    const result: SchemaInternals = decode.run.call(decode, { _tag: "Some", value: encoded }, {});
    const option: SchemaInternals = result?._tag === "Success" ? result.value : undefined;
    asset = option?._tag === "Some" ? option.value : undefined;
  } else {
    return "host media schema has no decode transformation";
  }
  if (!isClassInstance(asset) || asset.source !== encoded.source) {
    return "host media schema decode did not return an asset";
  }
  return asset as unknown as MediaAsset;
}

/** OpenCode's own `Media.Asset` for a base64 payload, or why neither way produced one. */
export function hostMediaAsset(data: string, mediaType: string): MediaAsset | string {
  const encoded: EncodedAsset = { source: { type: "base64", data, mediaType } };
  let first = "no Media.Asset seen in this process";
  const { asset } = learned();
  if (asset) {
    try {
      return new asset(encoded);
    } catch (error) {
      first = `remembered asset class threw: ${String(error)}`;
    }
  }
  let second: string;
  try {
    const decoded = decodeThroughHostSchema(encoded);
    if (typeof decoded !== "string") return decoded;
    second = decoded;
  } catch (error) {
    second = `host media schema decode threw: ${String(error)}`;
  }
  return `${first}; ${second}`;
}
