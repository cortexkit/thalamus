import { failure } from "../transport.mjs";

// Match the shared Rust cleaner: a malformed tag can end in punctuation (like
// §7!) or an emoji, consumed as one whole Unicode character. Preserve decimal
// section references; the digit lookahead prevents regex backtracking from
// turning §12.3 into a dangling §1 followed by 2.3.
export function cleanModelText(text) {
  return text
    .replace(/^(?:§[0-9]+§\s*)+/u, "")
    .replace(/§[0-9]+§/gu, "")
    .replace(/§[0-9]+">(?:§(?:[0-9]+§)?)?/gu, "")
    .replace(/§[0-9]+(?![0-9]|\.[0-9])[^\s§\w.]?/gu, "")
    .replace(/§/gu, "")
    .trim();
}

// The producing run's frozen flag decides exposure, not the current session's
// setting: switching tags off must not expose notation from earlier tagged runs.
export function exposeModelText(text, tagRendered) {
  return tagRendered ? cleanModelText(text) : text;
}

const textOf = (value) => typeof value === "string" ? value : "";

function counts({ role, part, tagRendered }) {
  if (part?.type === "text") {
    const text = textOf(part.text);
    return (role === "assistant" ? exposeModelText(text, tagRendered) : text).length > 0;
  }
  if (part?.type !== "tool") return false;
  const state = part.state;
  if (state?.status === "completed") {
    if (textOf(state.output).length > 0) return true;
    return Array.isArray(state.attachments) && state.attachments.length > 0
      && state.attachments.every((file) => typeof file?.mime === "string" && file.mime.startsWith("image/"));
  }
  if (state?.status === "error") {
    const output = state.metadata?.interrupted === true && typeof state.metadata.output === "string"
      ? state.metadata.output : state.error;
    return textOf(output).length > 0;
  }
  return false;
}

// Call with only the new suffix in steady state, using the cached prefix's
// highest number as checkpoint and no cut. A rebuild supplies the module's
// checkpoint and cut; input order is already the order the model reads.
export function numberParts(checkpoint, cutMid, partsInRenderOrder) {
  if (!Number.isSafeInteger(checkpoint) || checkpoint < 0) throw failure("invalid_checkpoint");
  const start = cutMid == null ? 0 : partsInRenderOrder.findIndex(({ mid }) => mid === cutMid);
  if (start < 0) throw failure("cut_missing");
  let highest = checkpoint;
  return partsInRenderOrder.map((part, index) => {
    if (index < start || !counts(part)) return null;
    if (highest === Number.MAX_SAFE_INTEGER) throw failure("numbering_overflow");
    return ++highest;
  });
}
