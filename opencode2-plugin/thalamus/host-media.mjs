// Attachment payloads in OpenCode's own `Media.Asset` class.
//
// From OpenCode 2.0.15 a media part carries its bytes in a `Media.Asset` instance, and
// after the `context` hook OpenCode rebuilds every message with `Message.make`, whose
// schema checks `value instanceof Asset`. Rows restored below a compaction marker
// (restore.mjs) are built by this plugin, not by OpenCode, so their attachments need an
// instance of OpenCode's own class. The plugin can't import it: a second copy of the
// package has a different `Asset`, which fails that check. Two ways to get one, in order:
// 1. The constructor of any `Media.Asset` OpenCode itself put in a request this process
//    saw: `new Asset({ source: { type: "base64", data, mediaType } })` is what OpenCode's
//    own `Media.base64(data, mediaType)` does when it renders a stored row.
// 2. OpenCode's schema, reached from a request message's class: the content union's
//    "media" member, its `media` field (`Media.AssetSchema`), and that field's decode
//    transformation, which is OpenCode's `new Asset(encoded)`. It depends on Effect
//    Schema internals, so every step is checked and any mismatch counts as unavailable.
// Follows Magic Context's standalone OpenCode 2 plugin (`fold/host-media.ts`).

const isRecord = (value) => typeof value === "object" && value !== null && !Array.isArray(value);

function isClassInstance(value) {
  if (!isRecord(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype !== Object.prototype && prototype !== null;
}

let rememberedAssetClass;
let rememberedMessageClass;

/** Learn OpenCode's message class and, when present, its `Media.Asset` class from a request's messages. */
export function rememberHostMedia(messages) {
  for (const message of messages ?? []) {
    if (!isClassInstance(message)) continue;
    rememberedMessageClass ??= Object.getPrototypeOf(message).constructor;
    if (rememberedAssetClass) return;
    if (!Array.isArray(message.content)) continue;
    for (const part of message.content) {
      if (!isRecord(part) || part.type !== "media") continue;
      if (isClassInstance(part.media) && isRecord(part.media.source)) {
        rememberedAssetClass = Object.getPrototypeOf(part.media).constructor;
        return;
      }
    }
  }
}

/** Forget what earlier requests taught this process (tests only). */
export function resetHostMediaForTests() {
  rememberedAssetClass = undefined;
  rememberedMessageClass = undefined;
}

function decodeThroughHostSchema(encoded) {
  const messageClass = rememberedMessageClass;
  if (!messageClass) return "no host message class seen";
  const members = messageClass.fields?.content?.value?.members;
  if (!Array.isArray(members)) return "host content schema has no union members";
  const mediaPart = members.find((member) => member?.fields?.type?.ast?.literal === "media");
  const encoding = mediaPart?.fields?.media?.ast?.encoding;
  const decode = Array.isArray(encoding) ? encoding[0]?.transformation?.decode : undefined;
  if (typeof decode?.run !== "function") return "host media schema has no decode transformation";
  const result = decode.run.call(decode, { _tag: "Some", value: encoded }, {});
  const option = result?._tag === "Success" ? result.value : undefined;
  const asset = option?._tag === "Some" ? option.value : undefined;
  if (!isClassInstance(asset) || asset.source !== encoded.source) {
    return "host media schema decode did not return an asset";
  }
  return asset;
}

/** OpenCode's own `Media.Asset` for a base64 payload, or why neither way produced one. */
export function hostMediaAsset(data, mediaType) {
  const encoded = { source: { type: "base64", data, mediaType } };
  let first = "no Media.Asset seen in this process";
  if (rememberedAssetClass) {
    try {
      return new rememberedAssetClass(encoded);
    } catch (error) {
      first = `remembered asset class threw: ${String(error)}`;
    }
  }
  let second;
  try {
    const decoded = decodeThroughHostSchema(encoded);
    if (typeof decoded !== "string") return decoded;
    second = decoded;
  } catch (error) {
    second = `host media schema decode threw: ${String(error)}`;
  }
  return `${first}; ${second}`;
}
