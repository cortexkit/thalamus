import { exposeModelText, numberParts } from "../shim/tags.mjs";

// Save only assistant text through the producing run's policy. Signed thinking
// and tool arguments are opaque provider data, not text the extension may edit.
export function cleanReply(message, tagRendered) {
  if (message?.role !== "assistant" || !tagRendered) return undefined;
  const content = typeof message.content === "string"
    ? exposeModelText(message.content, tagRendered)
    : message.content.map((part) => part.type === "text" && typeof part.text === "string"
      ? { ...part, text: exposeModelText(part.text, tagRendered) } : part);
  return { message: { ...message, content } };
}

function slots(message, tagRendered) {
  const summary = message.role === "branchSummary";
  const content = summary ? message.summary : message.content;
  const parts = typeof content === "string" ? [{ type: "text", text: content }] : content ?? [];
  const text = (part) => typeof part.text === "string"
    ? exposeModelText(part.text, message.role === "assistant" && tagRendered) : "";
  const firstText = parts.findIndex((part) => part.type === "text" && text(part).length > 0);
  const media = parts.findIndex((part) => part.type === "image" || part.type === "file");
  const toolSlot = firstText >= 0 ? firstText : media;
  return parts.map((part, index) => ({ part, index,
    text: part.type === "text" ? text(part) : null,
    counts: message.role === "toolResult" ? index === toolSlot
      : (summary || ["user", "assistant", "custom"].includes(message.role))
        && part.type === "text" && text(part).length > 0,
    label: firstText < 0 && index === media
      ? (parts.filter((p) => p.type === "image" || p.type === "file").every((p) => p.type === "image") ? "[image]" : "[media]") : null,
  }));
}

// A view's text replacement may carry the tag it was numbered with; the window owns
// the visible prefix, so a leading one is removed before the window adds its own.
const leadingTag = /^§\d+§ /;

// Pi's structural key is the post-edit content index, including unnumbered
// thinking/images/calls. A tool result consumes one number for its whole output.
// `edits` maps an entry id to its view part edits by block index. Numbers are taken
// before edits apply, so a removed or replaced block never renumbers the rest; a
// replaced block is the provider's and shows no tag.
export function tagRows(rows, { checkpoint = 0, cutMid = null, renderTags = false, bits = new Map(),
  edits = new Map() } = {}) {
  const order = [];
  const indexed = rows.map((row) => {
    // A null context-edit replacement keeps its ordinal and the cut anchor.
    if (!row.messages.length) order.push({ mid: row.mid, counts: false });
    return { ...row, indexed: row.messages.map((message) => {
      const values = slots(message, bits.get(row.mid) ?? false);
      const start = order.length;
      for (const value of values) order.push({ mid: row.mid, counts: value.counts });
      if (!values.length) order.push({ mid: row.mid, counts: false });
      return { message, values, start };
    }) };
  });
  const numbers = numberParts(checkpoint, cutMid, order, (slot) => slot.counts);
  const tags = new Map();
  let highest = checkpoint;
  const output = indexed.map((row) => ({ mid: row.mid, messages: row.indexed.map(({ message, values, start }) => {
    const rowEdits = edits.get(row.mid);
    // Part keys index one message's served content; a row that converts to several
    // context messages has no such key.
    if (rowEdits && row.indexed.length !== 1) throw Object.assign(new Error("invalid_view"), { code: "invalid_view" });
    const content = [];
    for (const [offset, value] of values.entries()) {
      const n = numbers[start + offset];
      // The number belongs to the stored part whatever the view does with it, so the
      // reported tags stay the stored numbering.
      if (n !== null) {
        highest = Math.max(highest, n);
        if (!tags.has(row.mid)) tags.set(row.mid, []);
        if (renderTags) tags.get(row.mid).push({ part_id: String(value.index), n });
      }
      const edit = rowEdits?.get(value.index);
      if (edit?.op === "remove_part") continue;
      if (edit?.op === "replace_part") {
        content.push(structuredClone(edit.value));
        continue;
      }
      const prefix = n === null || !renderTags ? "" : `§${n}§ `;
      if (edit?.op === "replace_text") {
        const text = edit.text.replace(leadingTag, "");
        content.push(typeof value.part === "object" && value.part !== null && value.part.type === "text"
          ? { ...value.part, text: prefix + text } : { type: "text", text: prefix + text });
        continue;
      }
      if (value.text !== null) content.push({ ...value.part, text: prefix + value.text });
      else {
        if (prefix && value.label) content.push({ type: "text", text: prefix + value.label });
        content.push(value.part);
      }
    }
    if (message.role === "branchSummary") return { ...message, summary: content[0]?.text ?? "" };
    return { ...message, content: typeof message.content === "string" ? content[0]?.text ?? "" : content };
  }) }));
  return { rows: output, highest, tags };
}
