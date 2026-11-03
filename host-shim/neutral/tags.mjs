import { failure } from "./deadline.mjs";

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

// Call with only the new suffix in steady state, using the cached prefix's
// highest number as checkpoint and no cut. A rebuild supplies the module's
// checkpoint and cut; input order is already the order the model reads.
export function numberParts(checkpoint, cutMid, partsInRenderOrder, counts) {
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
