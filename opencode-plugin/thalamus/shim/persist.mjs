import { createPersistence as createNeutralPersistence } from "./neutral/persist.mjs";
export { ordinalMap, ordinalRanges } from "./neutral/persist.mjs";

// OpenCode's landing edits address tool output and identify inserted messages by info.id.
function mergeLanding(value, landed) {
  const edits = [...value.view.edits];
  for (const edit of landed.landing_edits ?? []) if (!edits.some((known) => known.op === edit.op && (edit.op === "append"
    ? known.mid === edit.mid && known.part === edit.part && known.text === edit.text
    : edit.op === "insert" && known.anchor_mid === edit.anchor_mid && known.messages?.[0]?.info?.id === edit.messages?.[0]?.info?.id))) edits.push(edit);
  for (const receipt of value.landing_receipts) if (!edits.some((edit) => edit.op === "append" && edit.mid === receipt.mid && edit.part === receipt.part && edit.text === receipt.rendered)) edits.push({ op: "append", mid: receipt.mid, part: receipt.part, field: "output", text: receipt.rendered });
  return { view_version: Math.max(2 ** 52, value.view.view_version + 1), edits };
}

export function createPersistence(directory, sessionID) {
  return createNeutralPersistence(directory, sessionID, { mergeLanding });
}
