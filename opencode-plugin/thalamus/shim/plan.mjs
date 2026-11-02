// Render a step's OpenCode 1 messages from a compaction view's render plan, as the
// compaction contract defines it (`cortexkit-role-compaction`, whose CONTRACT.md names
// its rules by id; this is W6.3).
//
// The module computes the plan with the view library when a view applies, over the
// messages it has stored, and sends it here as data:
//
//   { items, drop, through, last_tag }
//
// - `items`: the library's plan items in render order. An `entry` item names a stored
//   message and the contract parts it keeps, each with its number, whether its prefix is
//   rendered, a label for a result that has only attachments, and field replaces. An
//   `insert` item is a message the view adds (the history head), rendered with exactly
//   its texts and never numbered.
// - `drop`: by message id, the contract parts of a kept message that the view left out.
//   Host parts that aren't contract parts (step markers, snapshots, empty separators)
//   are never named, and stay with their message.
// - `through`: the newest message the plan covers. A message up to it that no item
//   names is left out: the view dropped it, or it's the host's marker.
// - `last_tag`: the highest number given to any part the plan covers, kept or not. The
//   step's newer messages are numbered after it (shim/numbered.mjs).
//
// Everything a plan keeps goes out as the host stored it, apart from the prefix and the
// replaced fields, so signatures and provider metadata stay byte-identical.

import { numberAfter } from "./numbered.mjs";

const prefix = (tag) => `\u00a7${tag}\u00a7 `;

// What OpenCode sends for parts with no text of their own (message-v2.ts); the
// module's mapping (neutral/opencode1.rs) uses the same strings.
export const COMPACTION_PROMPT = "What did we do so far?";
export const SUBTASK_PROMPT = "The following tool was executed by the user";
export const INTERRUPTED_CALL = "[Tool execution was interrupted]";
export const CLEARED_RESULT = "[Old tool result content cleared]";

const stale = () => Object.assign(new Error("plan_stale"), { code: "plan_stale" });
const isInline = (file) => typeof file?.url === "string" && file.url.startsWith("data:") && file.url.includes(",");
const attachmentId = (file, index) => (typeof file?.id === "string" ? file.id : `#${index}`);

// The result text OpenCode sends for a tool part, and where it lives in the part.
function result(part) {
  const state = part.state ?? {};
  if (state.status === "completed") {
    return state.time?.compacted ? { field: "cleared", text: CLEARED_RESULT } : { field: "output", text: state.output ?? "" };
  }
  if (state.status === "error") {
    if (state.metadata?.interrupted === true && typeof state.metadata.output === "string") {
      return { field: "interrupted", text: state.metadata.output };
    }
    return { field: "error", text: state.error ?? "" };
  }
  return { field: "unfinished", text: INTERRUPTED_CALL };
}

// Write `text` as the tool part's result, where OpenCode reads it for that status.
function withResult(part, text) {
  const state = part.state ?? {};
  const { field } = result(part);
  if (field === "output") return { ...part, state: { ...state, output: text } };
  if (field === "cleared") {
    const { compacted: _, ...time } = state.time ?? {};
    return { ...part, state: { ...state, output: text, time } };
  }
  if (field === "interrupted") return { ...part, state: { ...state, metadata: { ...state.metadata, output: text } } };
  // An error, or a call that never finished, which OpenCode sends as an error.
  return { ...part, state: { ...state, status: "error", error: text } };
}

// A finished call with no text whose only content is attachments the model is sent.
function emptyResultLabel(part) {
  const state = part.state ?? {};
  if (state.status !== "completed" || state.time?.compacted || (state.output ?? "") !== "") return null;
  const files = (state.attachments ?? []).filter(isInline);
  if (!files.length) return null;
  return files.every((file) => typeof file.mime === "string" && file.mime.startsWith("image/")) ? "[image]" : "[file]";
}

// A part rendered as plain text in place of what it was, keeping its ids.
function asText(part, text) {
  const out = { id: part.id, type: "text", text };
  if (part.sessionID !== undefined) out.sessionID = part.sessionID;
  if (part.messageID !== undefined) out.messageID = part.messageID;
  return out;
}

function replace(part, { field, value }) {
  if (field === "text") return part.type === "text" ? { ...part, text: value } : asText(part, value);
  if (field === "output") return withResult(part, value);
  if (field === "attachments") {
    const keep = new Set(value);
    const attachments = (part.state?.attachments ?? []).filter((file, index) => keep.has(attachmentId(file, index)));
    return { ...part, state: { ...part.state, attachments } };
  }
  if (field.startsWith("input.")) {
    const key = field.slice("input.".length);
    return { ...part, state: { ...part.state, input: { ...part.state?.input, [key]: value } } };
  }
  throw stale();
}

// Render one contract part with its plan instruction: replaces, then the prefix.
function renderPart(role, part, instruction, clean) {
  let rendered = part;
  for (const change of instruction.replace ?? []) rendered = replace(rendered, change);
  if (!instruction.prefix || instruction.tag == null) return rendered;
  const tag = prefix(instruction.tag);
  if (rendered.type === "text") {
    return { ...rendered, text: tag + (role === "assistant" ? clean(rendered.text) : rendered.text) };
  }
  if (rendered.type === "compaction") return asText(rendered, tag + COMPACTION_PROMPT);
  if (rendered.type === "subtask") return asText(rendered, tag + SUBTASK_PROMPT);
  if (rendered.type === "tool") {
    const label = instruction.empty_result_label ?? emptyResultLabel(rendered);
    return withResult(rendered, tag + (label ?? result(rendered).text));
  }
  return rendered;
}

function renderMessage(message, instructions, dropped, clean) {
  const role = message.info?.role;
  const parts = [];
  for (const part of message.parts ?? []) {
    if (dropped.has(part.id)) continue;
    const instruction = instructions.get(part.id);
    parts.push(instruction ? renderPart(role, part, instruction, clean) : part);
  }
  return { ...message, parts };
}

function inserted(item, session, model) {
  const info = { id: item.id, sessionID: session, role: item.role, time: { created: 0 } };
  if (item.role === "assistant" && model) Object.assign(info, { providerID: model.providerID, modelID: model.modelID });
  const parts = item.texts.map((text, index) => ({ id: `${item.id}-${index}`, sessionID: session, messageID: item.id, type: "text", text }));
  return { info, parts };
}

// Render `messages`, the step's messages as OpenCode hands them to the transform hook,
// from `plan`. `clean` cleans a reply's text of tag notation (the view library's
// `clean_reply`). `model` is `{providerID, modelID}` of the step, for inserted replies.
// Throws `plan_stale` when the messages no longer hold what the plan names.
export function renderWithPlan(messages, plan, { clean, model } = {}) {
  const at = new Map(messages.map((message, index) => [message.info?.id, index]));
  const through = plan.through == null ? -1 : at.get(plan.through);
  if (through === undefined) throw stale();
  const session = messages.find((message) => message.info?.sessionID)?.info.sessionID;
  const out = [];
  for (const item of plan.items) {
    if (item.item === "insert") {
      out.push(inserted(item, session, model));
      continue;
    }
    const index = at.get(item.mid);
    if (index === undefined || index > through) throw stale();
    const instructions = new Map(item.parts.map((part) => [part.id, part]));
    out.push(renderMessage(messages[index], instructions, new Set(plan.drop?.[item.mid] ?? []), clean));
  }
  const newer = messages.slice(through + 1);
  const numbers = numberAfter(plan.last_tag ?? 0, newer);
  for (const message of newer) {
    const tags = numbers.get(message.info?.id);
    const instructions = new Map([...(tags ?? [])].map(([id, tag]) => [id, { id, tag, prefix: true }]));
    out.push(renderMessage(message, instructions, new Set(), clean));
  }
  return out;
}
