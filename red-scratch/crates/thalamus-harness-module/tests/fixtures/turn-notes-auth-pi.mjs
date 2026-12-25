// A stand-in for the Anthropic auth plugin's turn-note pass in Pi, loaded beside the
// thalamus extension by the module's real Pi tests. Before every provider request it does
// what the auth plugin does with the routing accessor the thalamus extension installs:
//
// - reports whether the request's model takes turn notes, once per session and model and
//   again only when the answer changes. The answer comes from `supported.json` in Pi's
//   working folder (`{"<model id>": true}`), so a test can switch it while Pi runs;
// - asks `turn_notes()` for the session's live notes and, on a model that takes them,
//   puts each one in the request body as a system message right after the tool result
//   whose call it names; a note whose call isn't in the body is reported skipped, once
//   per session and call;
// - reports, with the same answer, whether it places plan notes for the model, and puts
//   each text `plan_notes()` lists as a system message right after the user message the
//   note's timestamp names (found by that stored message's text, since the provider body
//   carries no timestamps); a note whose message isn't in the body is reported
//   unanchored;
// - logs what it was given, one JSON line per request, to `seen.jsonl` in that folder.
//
// The probe provider speaks the OpenAI chat format, so a tool result is a `tool` message
// carrying the provider's call id (Pi's `toolCallId`) in `tool_call_id`.
import { appendFileSync, readFileSync } from "node:fs";
import { join } from "node:path";

function takesNotes(folder, model) {
  try {
    return JSON.parse(readFileSync(join(folder, "supported.json"), "utf8"))[model] === true;
  } catch {
    return false;
  }
}

// A message's text: its string content, or its text blocks joined.
function textOf(content) {
  return typeof content === "string" ? content
    : Array.isArray(content) ? content.filter((block) => block?.type === "text").map((block) => block.text).join("") : "";
}

export default function turnNotesAuthStandIn(pi) {
  const folder = process.cwd();
  const reported = new Map();
  const skipped = new Set();
  pi.on("before_provider_request", (event, ctx) => {
    const session = ctx.sessionManager.getSessionId();
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(session);
    if (!handle) return undefined;
    const model = ctx.model?.id;
    const supported = takesNotes(folder, model);
    const key = `${session}\n${model}`;
    if (reported.get(key) !== supported) {
      reported.set(key, supported);
      handle.report({ kind: "turn_notes_supported", model, supported });
      handle.report({ kind: "plan_notes_supported", model, supported });
    }
    const notes = typeof handle.turn_notes === "function" ? handle.turn_notes() : [];
    const body = structuredClone(event.payload);
    const placed = [];
    if (supported && Array.isArray(body?.messages)) {
      for (const note of notes) {
        const at = body.messages.findIndex(
          (message) => message.role === "tool" && message.tool_call_id === note.after_tool_use_id);
        if (at < 0) {
          const once = `${session}\n${note.after_tool_use_id}`;
          if (!skipped.has(once)) {
            skipped.add(once);
            handle.report({ kind: "turn_note_skipped", after_tool_use_id: note.after_tool_use_id, reason: "anchor_missing" });
          }
          continue;
        }
        body.messages.splice(at + 1, 0, { role: "system", content: note.text });
        placed.push(note.after_tool_use_id);
      }
    }
    const planNotes = typeof handle.plan_notes === "function" ? handle.plan_notes() : [];
    const planned = [];
    if (supported && Array.isArray(body?.messages)) {
      for (const note of planNotes) {
        const stored = ctx.sessionManager.getEntries().find(
          (entry) => entry.type === "message" && entry.message.role === "user" && entry.message.timestamp === note.after_user_timestamp);
        const text = stored ? textOf(stored.message.content) : undefined;
        const at = text === undefined ? -1 : body.messages.findIndex(
          (message) => message.role === "user" && textOf(message.content).includes(text));
        if (at < 0) {
          handle.report({ kind: "plan_note_unanchored", after_user_timestamp: note.after_user_timestamp });
          continue;
        }
        body.messages.splice(at + 1, 0, ...note.texts.map((content) => ({ role: "system", content })));
        planned.push(note.after_user_timestamp);
      }
    }
    appendFileSync(join(folder, "seen.jsonl"),
      `${JSON.stringify({ session, model, supported, notes, placed, plan_notes: planNotes, planned })}\n`);
    return placed.length > 0 || planned.length > 0 ? body : undefined;
  });
}
