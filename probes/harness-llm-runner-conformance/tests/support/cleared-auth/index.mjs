// A stand-in for the Anthropic auth plugin's turn-note pass, loaded into the conformance
// rig's OpenCode 2 server only when the run opts into the kit's cleared-ride cases
// (THALAMUS_TEST_TURN_SYSTEM_CLEARED=1). On every primary model request it does what the
// auth plugin does with the routing accessor the thalamus plugin installs:
//
// - reports whether the request's model takes turn notes, once per session and model and
//   again only when the answer changes. The answer is whether the model's route clears a
//   turn-scoped system message at the next user message: `supported.json` in the folder
//   THALAMUS_TEST_TURN_NOTES names (`{"<model id>": true}`), which the rig writes as the
//   kit configures each fixture's route;
// - asks `turn_notes()` for the session's live notes and, on a model that takes them,
//   puts each one in the request body right after the tool result whose call it names, as
//   a system message carrying the clearing marker the provider route clears it by
//   (`clear_at: "next_user_message"`). The rig's model observes that marker. A note whose
//   call isn't in the body is reported skipped, once per session and call.
//
// The conformance provider speaks the OpenAI chat format, where a tool result is a `tool`
// message naming the call in `tool_call_id`; the Anthropic-protocol provider carries it as
// a `tool_result` block naming the call in `tool_use_id`, inside a user message.
import { readFileSync } from "node:fs";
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

// Whether `message` holds the result of the call `id`, in either protocol's shape.
function carries(message, id) {
  if (message.role === "tool") return message.tool_call_id === id;
  return message.role === "user" && Array.isArray(message.content)
    && message.content.some((block) => block?.type === "tool_result" && block.tool_use_id === id);
}

export default {
  id: "cleared-turn-notes-auth-stand-in",
  async setup(ctx) {
    if (!folder) return;
    const place = async (draft) => {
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
      if (!supported) return;
      const notes = typeof handle.turn_notes === "function" ? handle.turn_notes() : [];
      if (notes.length === 0) return;
      const body = await draft.request.clone().json();
      if (!Array.isArray(body?.messages)) return;
      let placed = 0;
      for (const note of notes) {
        const at = body.messages.findIndex((message) => carries(message, note.after_tool_use_id));
        if (at < 0) {
          const once = `${draft.sessionID}\n${note.after_tool_use_id}`;
          if (!skipped.has(once)) {
            skipped.add(once);
            handle.report({ kind: "turn_note_skipped", after_tool_use_id: note.after_tool_use_id, reason: "anchor_missing" });
          }
          continue;
        }
        // After the result, and after any note already placed after it, in landing order.
        let after = at + 1;
        while (body.messages[after]?.clear_at === "next_user_message") after += 1;
        body.messages.splice(after, 0, { role: "system", content: note.text, clear_at: "next_user_message" });
        placed += 1;
      }
      if (placed > 0) draft.request = new Request(draft.request, { body: JSON.stringify(body) });
    };
    for (const providerID of ["conformance", "conformance-anthropic"]) {
      await ctx.session.hook("http.request", place, { providerID });
    }
  },
};
