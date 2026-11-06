// Thalamus's mod for the Claude Code sessions the module hosts.
//
// The module starts each hosted session's `claude` process with the plan's system text
// (`--system-prompt`) and the plan's tools (its MCP server, as the only tool source), and
// loads this folder with `--plugin-dir`. Claude Code would still add text of its own to
// every model request; this mod removes all of it, so a request carries only the plan's
// system text, the plan's tools and the conversation:
//
// - `prompt.attachment`: the messages Claude Code injects on its own as a request is built:
//   the environment block, the model's name, the date, the `<total_tokens>` counters, the
//   deferred-tool, agent and skill listings, the git attribution reminder, and every other
//   reminder, mode notice or mentioned file. Only a prompt delivered into a running turn
//   (a steer, which Claude Code calls `queued_command`) is kept: it is the conversation.
// - `prompt.context`: the context blocks Claude Code puts in a conversation's first user
//   message: instruction files (`claudeMd`), the date (`currentDate`), a signed-in
//   account's e-mail (`userEmail`), and any other.
// - `prompt.compose`: Claude Code's own system prompt sections, which the plan's text
//   replaces. (Claude Code skips this hook when it is given `--system-prompt`.)
// - `attribution.text`: the commit and pull request credit lines Claude Code asks the model
//   to write.
//
// How Claude Code runs this file: hooks.json names it as the plugin's hooks module, and
// Claude Code calls `register(on)` once. Each hook has the shape `($, e, next)`: `$` is
// Claude Code's interface, `e` the event's input, and `next(e)` runs Claude Code's own
// behaviour. Claude Code checks this file's source before loading it and refuses some
// forms (`$` may appear only as `$.noun.method(...)` inside a hook), and runs it in a
// worker without Node's APIs; none of the hooks here need `$`.
//
// No hook here may throw. Claude Code skips a hook that throws and runs its own behaviour
// in its place, which would put the injected text back (or, for a compaction, ask the
// model for a summary). So every hook answers the stripped form whatever its input.

// Attachment kinds that carry the conversation rather than Claude Code's own text. Every
// other kind is dropped, including kinds a later Claude Code adds: Claude Code's
// declarations say builds add and retire kinds, so a list of kinds to drop would let a new
// injection through.
const KEPT_ATTACHMENTS = new Set(["queued_command"]);

// The reason a compaction is refused with, which Claude Code logs.
const NOT_COMPACTED = "thalamus: this session's compaction belongs to the runner";

// What `prompt.attachment` answers: the attachment's text when it is kept, `null` to leave
// it out of the request.
export async function attachment(e, next) {
  try {
    if (!KEPT_ATTACHMENTS.has(e?.type)) return { text: null };
    const answer = await next(e);
    if (typeof answer?.text === "string") return { text: answer.text };
    return { text: typeof e.text === "string" ? e.text : null };
  } catch {
    // Kept as Claude Code handed it, when that is still readable; dropped otherwise.
    try {
      return { text: KEPT_ATTACHMENTS.has(e?.type) && typeof e.text === "string" ? e.text : null };
    } catch {
      return { text: null };
    }
  }
}

export function register(on) {
  on("prompt.attachment", async ($, e, next) => attachment(e, next));

  // No context block reaches the model, and no instruction file stands behind one.
  on("prompt.context", () => ({ blocks: [], instructionFiles: [] }));

  on("prompt.compose", () => ({ sections: [] }));

  on("attribution.text", () => ({ text: "" }));

  // Compaction. Claude Code runs a hosted session with compaction switched off
  // (DISABLE_COMPACT=1), so this hook does not fire today. Were a compaction to start
  // anyway, it is refused: Claude Code's own would ask the model for a summary of the
  // session, and a hosted session is compacted only by the runner. The runner's compaction
  // (answering `/compact` with the runner's marker text and no model call) goes here.
  on("session.compact", () => ({ skip: NOT_COMPACTED }));
}
