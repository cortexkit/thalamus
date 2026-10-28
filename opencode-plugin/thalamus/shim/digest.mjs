import { createHash } from "node:crypto";

// The one serialization the shim digests: JSON with every object's keys sorted
// (by UTF-16 code unit, JavaScript's default sort) and no whitespace. Values JSON
// cannot hold follow JSON.stringify: an undefined, function or symbol property is
// left out, and inside an array it becomes null. OpenCode rebuilds the message
// objects on every call, so the digest must not depend on key order or identity.
export function canonical(value) {
  if (value !== null && typeof value === "object" && typeof value.toJSON === "function") {
    return canonical(value.toJSON());
  }
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonical(item) ?? "null").join(",")}]`;
  }
  const fields = [];
  for (const key of Object.keys(value).sort()) {
    const text = canonical(value[key]);
    if (text !== undefined) fields.push(`${JSON.stringify(key)}:${text}`);
  }
  return `{${fields.join(",")}}`;
}

function pick(object, keys) {
  const out = {};
  if (!object || typeof object !== "object") return out;
  for (const key of keys) if (object[key] !== undefined) out[key] = object[key];
  return out;
}

// The parts of a tool state OpenCode 1.18.35 copies into the provider request
// (toModelMessagesEffect in session/message-v2.ts): status, input, and the output,
// attachments or error. When prune has set `time.compacted`, the request carries
// the text "[Old tool result content cleared]" instead of the output, so the view
// records whether the output is pruned, not the prune timestamp.
function toolState(state) {
  if (!state || typeof state !== "object") return null;
  const view = pick(state, ["status", "input"]);
  if (state.status === "completed") {
    view.output = state.output;
    view.compacted = Boolean(state.time?.compacted);
    if (Array.isArray(state.attachments)) view.attachments = state.attachments.map((file) => pick(file, ["mime", "url", "filename"]));
  } else if (state.status === "error") {
    view.error = state.error;
    if (state.metadata?.interrupted === true) view.interrupted = { output: state.metadata.output };
  }
  return view;
}

// The model-visible content of one part. Every part keeps at least its type, even
// one the provider never sees (step-finish, snapshot, patch, agent, retry), because
// view edits address parts by index: adding or removing any part must change the digest.
function partView(part) {
  if (!part || typeof part !== "object") return null;
  switch (part.type) {
    case "text": return pick(part, ["type", "text", "ignored", "metadata"]);
    case "reasoning": return pick(part, ["type", "text", "metadata"]);
    case "file": return pick(part, ["type", "mime", "url", "filename"]);
    case "tool": return { ...pick(part, ["type", "tool", "callID", "metadata"]), state: toolState(part.state) };
    default: return pick(part, ["type"]);
  }
}

// The info fields that shape the provider request. A user message's agent, model,
// system, tools and format select the request's agent, model, system prompt, tools
// and output format. For an assistant message, OpenCode replays its parts' provider
// metadata only when `providerID`/`modelID` match the request's model, and skips
// the whole message when it has an `error` other than an abort (an abort is
// recognized by the error's `name`, so the view keeps only that name). `agent`
// and `summary` (the compaction-summary flag) are set when the message is created.
// Left out are fields OpenCode writes after a message is complete and never sends
// to the model: a user message's `summary` (diffs written by session/summary.ts
// after the step starts), timestamps, tokens, cost, finish, structured output,
// path and mode.
function infoView(info) {
  if (info?.role === "user") return pick(info, ["id", "role", "agent", "model", "system", "tools", "format"]);
  if (info?.role === "assistant") {
    const view = pick(info, ["id", "role", "agent", "providerID", "modelID", "summary"]);
    view.error = info.error === undefined || info.error === null ? null : String(info.error.name ?? "");
    return view;
  }
  return pick(info, ["id", "role"]);
}

// What a message's digest covers: the content OpenCode sends to the model, and
// nothing it changes afterwards for its own bookkeeping.
export function modelView(message) {
  return { info: infoView(message?.info), parts: Array.isArray(message?.parts) ? message.parts.map(partView) : null };
}

// SHA-256, as 64 lowercase hex characters, of the canonical form of a message's
// model view.
export function digest(message) {
  return createHash("sha256").update(canonical(modelView(message)), "utf8").digest("hex");
}

// What the model saw of a stored message, as the runner keeps it to check at the next
// host start that the message wasn't changed while the host was stopped. Parts without
// an id are left out: OpenCode gives every stored part one, so a part without one is
// added for a single model step by a plugin (an effort marker, for example) and is not
// part of the stored message.
export function frozenDigest(message) {
  const parts = Array.isArray(message?.parts) ? message.parts.filter((part) => typeof part?.id === "string") : message?.parts;
  return digest({ ...message, parts });
}
