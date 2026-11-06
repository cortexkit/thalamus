// A stand-in for the Anthropic auth plugin's turn-note pass, loaded into the real OpenCode
// 2 server by the module's tests. On every primary model request it does what the auth
// plugin does with the routing accessor the thalamus bridge plugin installs:
//
// - reports whether the request's model takes turn notes, once per session and model and
//   again only when the answer changes. The answer comes from `supported.json` in the
//   folder THALAMUS_TEST_TURN_NOTES names (`{"<model id>": true}`), so a test can switch
//   it while the server runs;
// - asks `turn_notes()` for the session's live notes and, on a model that takes them,
//   puts each one in the request body as a system message right after the tool result
//   whose call it names; a note whose call isn't in the body is reported skipped, once
//   per session and call;
// - logs what it was given, one JSON line per request, to `seen.jsonl` in that folder.
//
// The probe provider speaks the OpenAI chat format, so a tool result is a `tool` message
// carrying the provider's call id in `tool_call_id`.
import { appendFileSync, readFileSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.THALAMUS_TEST_TURN_NOTES;
const reported = new Map();
const skipped = new Set();

function takesNotes(model) {
  try {
    return JSON.parse(readFileSync(join(folder, "supported.json"), "utf8"))[model] === true;
  } catch {
    return false;
  }
}

export default {
  id: "turn-notes-auth-stand-in",
  async setup(ctx) {
    if (!folder) return;
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary") return;
      const handle = globalThis[Symbol.for("cortexkit.routing")]?.(draft.sessionID);
      if (!handle) return;
      const model = draft.model.id;
      const supported = takesNotes(model);
      const key = `${draft.sessionID}\n${model}`;
      if (reported.get(key) !== supported) {
        reported.set(key, supported);
        handle.report({ kind: "turn_notes_supported", model, supported });
      }
      const notes = typeof handle.turn_notes === "function" ? handle.turn_notes() : [];
      const body = await draft.request.clone().json();
      const placed = [];
      if (supported) {
        for (const note of notes) {
          const at = body.messages.findIndex(
            (message) => message.role === "tool" && message.tool_call_id === note.after_tool_use_id);
          if (at < 0) {
            const once = `${draft.sessionID}\n${note.after_tool_use_id}`;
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
        `${JSON.stringify({ session: draft.sessionID, model, supported, notes, placed })}\n`);
      if (placed.length > 0) {
        draft.request = new Request(draft.request, { body: JSON.stringify(body) });
      }
    }, { providerID: "probe" });
  },
};
