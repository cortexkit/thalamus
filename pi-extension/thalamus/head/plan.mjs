// Render a step's Pi messages from a compaction view's render plan, as the compaction
// contract defines it (`cortexkit-role-compaction`, whose CONTRACT.md names its rules by
// id; this is W6.3). The module sends the plan as data; see the OpenCode plugin's
// shim/plan.mjs for its fields (`items`, `drop`, `through`, `last_tag`).
//
// Pi stores a tool's result in its own `toolResult` entry, while the contract folds the
// result into the call's part, so a result entry has no parts and the plan never names
// it. A result is rendered right after the message that holds its call, exactly when
// the plan keeps that call, with the call's prefix and replaced fields applied to it.
// Leaving it out would send the model a call with no result, which providers refuse.
//
// Part ids are a content block's index in the stored message, or a tool call's own id.
// Everything kept goes out as Pi stored it apart from the prefix and replaced fields,
// so thinking signatures stay byte-identical.

import { numberAfter } from "./numbered.mjs";

const prefix = (tag) => `\u00a7${tag}\u00a7 `;
const stale = () => Object.assign(new Error("plan_stale"), { code: "plan_stale" });
const blockId = (block, index) => (block?.type === "toolCall" && typeof block.id === "string" ? block.id : String(index));
const isText = (block) => block?.type === "text";

// A tool result's content with `instruction` applied: replaced text, kept attachments
// (image blocks, by their index), then the prefix in front of the result text.
function renderResult(message, instruction) {
  let blocks = typeof message.content === "string" ? [{ type: "text", text: message.content }] : [...(message.content ?? [])];
  for (const { field, value } of instruction.replace ?? []) {
    if (field === "output") {
      const first = blocks.findIndex(isText);
      blocks = blocks.filter((block) => !isText(block));
      blocks.splice(first < 0 ? 0 : first, 0, { type: "text", text: value });
    } else if (field === "attachments") {
      const keep = new Set(value);
      blocks = blocks.filter((block, index) => block?.type !== "image" || keep.has(String(index)));
    }
  }
  if (instruction.prefix && instruction.tag != null) {
    const tag = prefix(instruction.tag);
    // A result whose only content is images is shown as a label after the prefix. The
    // plan names it for stored results; newer ones work it out the same way.
    const text = blocks.filter(isText).map((block) => block.text).join("\n");
    const label = instruction.empty_result_label
      ?? (text === "" && blocks.some((block) => block?.type === "image") ? "[image]" : null);
    const first = blocks.findIndex(isText);
    const written = tag + (label ?? (first >= 0 ? blocks[first].text : ""));
    if (first >= 0) blocks[first] = { ...blocks[first], text: written };
    else blocks.unshift({ type: "text", text: written });
  }
  return { ...message, content: blocks };
}

// One message's content blocks with each part's instruction applied. Blocks the plan
// drops are left out; blocks that aren't parts (empty text) stay as they are.
function renderContent(message, instructions, dropped, clean) {
  const assistant = message.role === "assistant";
  const render = (block, instruction) => {
    let out = block;
    for (const { field, value } of instruction.replace ?? []) {
      if (field === "text") out = isText(out) ? { ...out, text: value } : { type: "text", text: value };
      else if (field.startsWith("input.") && out?.type === "toolCall") {
        out = { ...out, arguments: { ...out.arguments, [field.slice("input.".length)]: value } };
      }
    }
    if (instruction.prefix && instruction.tag != null && isText(out)) {
      out = { ...out, text: prefix(instruction.tag) + (assistant ? clean(out.text) : out.text) };
    }
    return out;
  };
  if (typeof message.content === "string") {
    const instruction = instructions.get("0");
    if (dropped.has("0")) return { ...message, content: [] };
    if (!instruction) return message;
    const block = render({ type: "text", text: message.content }, instruction);
    return { ...message, content: instruction.replace?.length ? [block] : block.text };
  }
  const content = (message.content ?? []).flatMap((block, index) => {
    const id = blockId(block, index);
    if (dropped.has(id)) return [];
    const instruction = instructions.get(id);
    return [instruction ? render(block, instruction) : block];
  });
  return { ...message, content };
}

function inserted(item) {
  return { role: item.role, content: item.texts.map((text) => ({ type: "text", text })), timestamp: 0 };
}

// Render `rows`, the session's entries in active-path order (`{id, entry}`) from at
// least the oldest one the plan names to Pi's leaf, from `plan`. `toMessages(entry)` gives an entry's
// context messages as Pi sends them; `clean` cleans a reply's text of tag notation (the
// view library's `clean_reply`). Returns the messages and, for each, the entry or
// inserted message it came from. Throws `plan_stale` when the rows no longer hold what
// the plan names.
export function renderWithPlan(rows, plan, { clean, toMessages }) {
  const at = new Map(rows.map((row, index) => [row.id, index]));
  const through = plan.through == null ? -1 : at.get(plan.through);
  if (through === undefined) throw stale();
  const messages = [];
  const sources = [];
  const emit = (message, source) => { messages.push(message); sources.push(source); };

  // Render one row with its instructions, then the result rows of the calls it keeps.
  const renderRow = (index, instructions, dropped, results) => {
    const row = rows[index];
    for (const message of toMessages(row.entry)) {
      if (message.role === "toolResult") continue;
      emit(renderContent(message, instructions, dropped, clean), row.id);
      if (message.role !== "assistant" || !Array.isArray(message.content)) continue;
      for (const [blockIndex, block] of message.content.entries()) {
        const id = blockId(block, blockIndex);
        if (block?.type !== "toolCall" || dropped.has(id)) continue;
        const result = results.get(block.id);
        if (result) emit(renderResult(result.message, instructions.get(id) ?? {}), result.id);
      }
    }
  };
  // Every stored result by its call's id; results are emitted beside their calls.
  const results = new Map();
  for (const row of rows) {
    if (row.entry?.type === "message" && row.entry.message?.role === "toolResult") {
      results.set(row.entry.message.toolCallId, { id: row.id, message: row.entry.message });
    }
  }

  for (const item of plan.items) {
    if (item.item === "insert") {
      emit(inserted(item), item.id);
      continue;
    }
    const index = at.get(item.mid);
    if (index === undefined || index > through) throw stale();
    const instructions = new Map(item.parts.map((part) => [part.id, part]));
    renderRow(index, instructions, new Set(plan.drop?.[item.mid] ?? []), results);
  }
  const newer = rows.slice(through + 1);
  const numbers = numberAfter(plan.last_tag ?? 0, newer.map((row) => row.entry));
  for (let index = through + 1; index < rows.length; index++) {
    const tags = numbers.get(rows[index].id);
    const instructions = new Map([...(tags ?? [])].map(([id, tag]) => [id, { id, tag, prefix: true }]));
    renderRow(index, instructions, new Set(), results);
  }
  return { messages, sources };
}
