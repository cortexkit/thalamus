import { numberParts as numberNeutralParts, exposeModelText } from "./neutral/tags.mjs";
export { cleanModelText, exposeModelText } from "./neutral/tags.mjs";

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
    return Array.isArray(state.attachments) && state.attachments.length > 0;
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
  return numberNeutralParts(checkpoint, cutMid, partsInRenderOrder, counts);
}
