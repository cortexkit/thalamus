// Render a step's Pi messages from a compaction view's render plan, as the compaction
// contract defines it (`cortexkit-role-compaction`, whose CONTRACT.md names its rules by
// id; this is W6.3). The module sends the plan as data; wire.ts declares its fields
// (`items`, `drop`, `through`, `last_tag`).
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

import { numberAfter } from "./numbered.ts";
import type { AgentMessage, ContentBlock, SessionEntry, TextBlock, ToolCallBlock, ToolResultMessage } from "../host.ts";
import type { HostPlan, PlanInsert, PlanPart } from "../wire.ts";

// A session entry in active-path order, as the renderer reads it: its id and the entry
// under the path's last context edit of it (step.ts `activeRows`).
export type Row = { id: string; entry: SessionEntry };
// A part's instruction: the plan's own, or a number for a newer entry's part.
type Instruction = Partial<PlanPart>;
// Pi's conversion of an entry to the messages it sends (`sessionEntryToContextMessages`).
export type ToMessages = (entry: SessionEntry) => AgentMessage[];
// A message as rendered: one of Pi's, or a copy with its content replaced.
type Rendered = AgentMessage & { content?: string | ContentBlock[] };

// Takes the numbers the model copied out of a reply, and with them every other section sign
// unless the reply keeps its own ("§ 433 BGB").
export type Clean = (text: string, keepsSigns: boolean) => string;

const prefix = (tag: number) => `\u00a7${tag}\u00a7 `;

// A reply's text as a request shows it: its number, then the text cleaned of the numbers
// the model echoed into it. The provider holds a reply's bytes from when the model wrote
// them, so any other form ends the cached prefix there; a text the model already started
// with the right number therefore stays as written unless cleaning removes more than white
// space. A reply numbered above `signsAbove` (`HostPlan.signs_above`) keeps its own section
// signs. The module has the same rule (`neutral::views::numbered_reply`).
export function numberedReply(tag: number, written: string, clean: Clean, epoch: number, signsAbove: number | undefined): string {
  const number = prefix(tag);
  const cleaned = clean(written, signsAbove !== undefined && tag > signsAbove);
  const own = number.trimEnd();
  if (epoch >= RENDER_EPOCH_OWN_BYTES && written.startsWith(own) && written.slice(own.length).trim() === cleaned) return written;
  return number + cleaned;
}
// A view edit this request couldn't render: the message and contract part its `replace`
// names, and the field it replaces. A `plan_stale` that one replace caused carries it, so
// the step can tell the module (`/pi/step/render_failed`), which then serves the view
// without that part's replaces. Any other `plan_stale` has
// none: an entry the plan names that Pi no longer holds isn't any one edit's fault.
export type FailedEdit = { mid?: string; part?: string; field?: string };
export const stale = (edit?: FailedEdit) =>
  Object.assign(new Error("plan_stale"), edit ? { code: "plan_stale", edit } : { code: "plan_stale" });
export const blockId = (block: ContentBlock | undefined, index: number) => (block?.type === "toolCall" && typeof block.id === "string" ? block.id : String(index));
const isText = (block: ContentBlock | undefined): block is TextBlock => block?.type === "text";

export const UNRECORDED_RENDER_EPOCH = 1;
export const RENDER_EPOCH_RESULT_EDITS = 3;
export const RENDER_EPOCH_OWN_BYTES = 7;

// A tool result's content with `instruction` applied: replaced text, kept attachments
// (image blocks, by their index), then the prefix in front of the result text.
function renderResult(message: ToolResultMessage, instruction: Instruction, epoch: number) {
  const stored: string | ContentBlock[] = message.content;
  let blocks: ContentBlock[] = typeof stored === "string" ? [{ type: "text", text: stored }] : [...(stored ?? [])];
  if (epoch >= RENDER_EPOCH_RESULT_EDITS) {
    const output = instruction.replace?.find((edit) => edit.field === "output");
    const attachments = instruction.replace?.find((edit) => edit.field === "attachments");
    const keep = attachments ? new Set(attachments.value) : undefined;
    if (keep && [...keep].some((id) => !blocks.some((block, at) => block.type === "image" && String(at) === id))) throw stale({ field: "attachments" });
    let wrote = false;
    // Attachments are Pi's image blocks; their ids refer to the stored list, not the
    // list after text is removed.
    blocks = blocks.flatMap<ContentBlock>((block, at) => {
      if (!isText(block)) return block.type !== "image" || !keep || keep.has(String(at)) ? [block] : [];
      if (!output) return [block];
      if (wrote) return [];
      wrote = true;
      return [{ ...block, text: output.value as string }];
    });
    if (output && !wrote) blocks.unshift({ type: "text", text: output.value as string });
  }
  for (const { field, value } of epoch >= RENDER_EPOCH_RESULT_EDITS ? [] : instruction.replace ?? []) {
    if (field === "output") {
      const first = blocks.findIndex(isText);
      blocks = blocks.filter((block) => !isText(block));
      blocks.splice(first < 0 ? 0 : first, 0, { type: "text", text: value as string });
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
    const written = tag + (label ?? (first >= 0 ? (blocks[first] as TextBlock).text : ""));
    if (first >= 0) blocks[first] = { ...(blocks[first] as TextBlock), text: written };
    else blocks.unshift({ type: "text", text: written });
  }
  return { ...message, content: blocks } as Rendered;
}

// One message's content blocks with each part's instruction applied. Blocks the plan
// drops are left out; blocks that aren't parts (empty text) stay as they are.
function renderContent(message: Rendered, instructions: Map<string, Instruction>, dropped: Set<string>,
  clean: Clean, epoch: number, signsAbove: number | undefined): Rendered {
  const assistant = message.role === "assistant";
  const render = (block: ContentBlock, instruction: Instruction) => {
    let out: ContentBlock = block;
    for (const { field, value } of instruction.replace ?? []) {
      if (field === "text") out = isText(out) ? { ...out, text: value as string } : { type: "text", text: value as string };
      else if (field.startsWith("input.") && out?.type === "toolCall") {
        out = { ...out, arguments: { ...out.arguments, [field.slice("input.".length)]: value } } as ToolCallBlock;
      }
    }
    if (instruction.prefix && instruction.tag != null && isText(out)) {
      out = { ...out, text: assistant ? numberedReply(instruction.tag, out.text, clean, epoch, signsAbove) : prefix(instruction.tag) + out.text };
    }
    return out;
  };
  if (typeof message.content === "string") {
    const instruction = instructions.get("0");
    if (dropped.has("0")) return { ...message, content: [] };
    if (!instruction) return message;
    // A text block stays a text block whatever its instruction replaces.
    const block = render({ type: "text", text: message.content }, instruction) as TextBlock;
    return { ...message, content: instruction.replace?.length ? [block] : block.text } as Rendered;
  }
  const content = (message.content ?? []).flatMap((block: ContentBlock, index: number) => {
    const id = blockId(block, index);
    if (dropped.has(id)) return [];
    const instruction = instructions.get(id);
    return [instruction ? render(block, instruction) : block];
  });
  return { ...message, content } as Rendered;
}

export function inserted(item: PlanInsert) {
  // An inserted message carries only its role and text, as the view gives them.
  return { role: item.role, content: item.texts.map((text) => ({ type: "text", text })), timestamp: 0 } as Rendered;
}

// Render `rows`, the session's entries in active-path order (`{id, entry}`) from at
// least the oldest one the plan names to Pi's leaf, from `plan`. `toMessages(entry)` gives an entry's
// context messages as Pi sends them; `clean` cleans a reply's text of tag notation (the
// view library's `clean_reply`). Returns the messages and, for each, the entry or
// inserted message it came from, and for each tool result the entry holding its call
// (`owners`), which rides are keyed by; and `last`, the highest number any part has after
// this render (the plan's own last number, or the last one given to a newer entry).
// Throws `plan_stale` when the rows no longer hold what the plan names.
export function renderWithPlan(rows: readonly Row[], plan: HostPlan,
  { clean, toMessages, epoch = UNRECORDED_RENDER_EPOCH }: { clean: Clean; toMessages: ToMessages; epoch?: number }) {
  const at = new Map(rows.map((row, index) => [row.id, index]));
  const through = plan.through == null ? -1 : at.get(plan.through);
  if (through === undefined) throw stale();
  const messages: AgentMessage[] = [];
  const sources: string[] = [];
  const owners: (string | undefined)[] = [];
  const emit = (message: Rendered, source: string, owner?: string) => {
    messages.push(message as AgentMessage); sources.push(source); owners.push(owner);
  };

  // Render one row with its instructions, then the result rows of the calls it keeps.
  const renderRow = (index: number, instructions: Map<string, Instruction>, dropped: Set<string>) => {
    const row = rows[index]!;
    const own = results.get(row.id);
    for (const message of toMessages(row.entry)) {
      if (message.role === "toolResult") continue;
      emit(renderContent(message as Rendered, instructions, dropped, clean, epoch, plan.signs_above), row.id);
      if (message.role !== "assistant" || !Array.isArray(message.content)) continue;
      for (const [blockIndex, block] of (message.content as ContentBlock[]).entries()) {
        const id = blockId(block, blockIndex);
        if (block?.type !== "toolCall" || dropped.has(id)) continue;
        const result = own?.get(block.id);
        if (!result) continue;
        try {
          emit(renderResult(result.message, instructions.get(id) ?? {}, epoch), result.id, row.id);
        } catch (error) {
          // The result's edits belong to its call: this entry's part `id`.
          const edit = (error as { edit?: FailedEdit } | null)?.edit;
          if (edit !== undefined) Object.assign(error as object, { edit: { ...edit, mid: row.id, part: id } });
          throw error;
        }
      }
    }
  };
  // Every stored result, by the entry holding its call and then the call's id. A model
  // may reuse a call id in a later step, so a result belongs to the newest entry before
  // it whose message holds a call with its id, never to every call with that id.
  const results = new Map<string, Map<string, { id: string; message: ToolResultMessage }>>();
  const holders = new Map<string, string>();
  for (const row of rows) {
    if (row.entry?.type !== "message") continue;
    const message = row.entry.message;
    if (message?.role === "assistant" && Array.isArray(message.content)) {
      for (const block of message.content as ContentBlock[]) {
        if (block?.type === "toolCall" && typeof block.id === "string") holders.set(block.id, row.id);
      }
    } else if (message?.role === "toolResult") {
      const owner = holders.get(message.toolCallId);
      if (owner === undefined) continue;
      const own = results.get(owner) ?? new Map();
      results.set(owner, own);
      if (!own.has(message.toolCallId)) own.set(message.toolCallId, { id: row.id, message: message as ToolResultMessage });
    }
  }

  for (const item of plan.items) {
    if (item.item === "insert") {
      emit(inserted(item), item.id);
      continue;
    }
    const index = at.get(item.mid);
    if (index === undefined || index > through) throw stale();
    const instructions = new Map<string, Instruction>(item.parts.map((part) => [part.id, part]));
    renderRow(index, instructions, new Set(plan.drop?.[item.mid] ?? []));
  }
  const newer = rows.slice(through + 1);
  const numbers = numberAfter(plan.last_tag ?? 0, newer.map((row) => row.entry));
  for (let index = through + 1; index < rows.length; index++) {
    const tags = numbers.get(rows[index]!.id);
    const instructions = new Map<string, Instruction>([...(tags ?? [])].map(([id, tag]) => [id, { id, tag, prefix: true }]));
    renderRow(index, instructions, new Set());
  }
  let last = plan.last_tag ?? 0;
  for (const tags of numbers.values()) last += tags.size;
  return { messages, sources, owners, last };
}
