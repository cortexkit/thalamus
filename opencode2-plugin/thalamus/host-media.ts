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

let rememberedAssetClass: AssetClass | undefined;
// The request message classes seen, each once. OpenCode 2.3 puts its system text in a
// message of its own class, whose content has no media member, ahead of the user and
// assistant messages; so the class that can decode media is found among them when it
// is needed, not taken from whichever message came first.
const rememberedMessageClasses: SchemaInternals[] = [];

/** Learn OpenCode's message classes and, when present, its `Media.Asset` class from a request's messages. */
export function rememberHostMedia(messages: readonly RequestMessage[] | undefined) {
  for (const message of messages ?? []) {
    if (!isClassInstance(message)) continue;
    const messageClass = Object.getPrototypeOf(message).constructor;
    if (!rememberedMessageClasses.includes(messageClass)) rememberedMessageClasses.push(messageClass);
    if (rememberedAssetClass) continue;
    if (!Array.isArray(message.content)) continue;
    for (const part of message.content as unknown[]) {
      if (!isRecord(part) || part.type !== "media") continue;
      if (isClassInstance(part.media) && isRecord(part.media.source)) {
        rememberedAssetClass = Object.getPrototypeOf(part.media).constructor;
        break;
      }
    }
  }
}

/** Forget what earlier requests taught this process (tests only). */
export function resetHostMediaForTests() {
  rememberedAssetClass = undefined;
  rememberedMessageClasses.length = 0;
}

// The media member of a message class's content union, if its content has one.
function mediaMember(messageClass: SchemaInternals): SchemaInternals {
  const members: SchemaInternals = messageClass?.fields?.content?.value?.members;
  if (!Array.isArray(members)) return undefined;
  return members.find((member: SchemaInternals) => member?.fields?.type?.ast?.literal === "media");
}

function decodeThroughHostSchema(encoded: EncodedAsset): MediaAsset | string {
  if (rememberedMessageClasses.length === 0) return "no host message class seen";
  const mediaPart: SchemaInternals = rememberedMessageClasses.map(mediaMember).find((member) => member);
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
  if (rememberedAssetClass) {
    try {
      return new rememberedAssetClass(encoded);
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
