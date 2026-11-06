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
    appendFileSync(join(folder, "seen.jsonl"),
      `${JSON.stringify({ session, model, supported, notes, placed })}\n`);
    return placed.length > 0 ? body : undefined;
  });
}
