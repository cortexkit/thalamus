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
// It also sets each run's model and effort (the runner's head selection), on every model
// request of the run: see `turn.step` below.
//
// How Claude Code runs this file: hooks.json names it as the plugin's hooks module, and
// Claude Code calls `register(on)` once. Each hook has the shape `($, e, next)`: `$` is
// Claude Code's interface, `e` the event's input, and `next(e)` runs Claude Code's own
// behaviour. Claude Code checks this file's source before loading it and refuses some
// forms (`$` may appear only as `$.noun.method(...)` inside a hook, and an environment
// variable's name only as a string literal), and runs it in a worker without Node's APIs.
// Only the `turn.step` hook uses `$`, to read the run's model and effort.
//
// No hook here may throw. Claude Code skips a hook that throws and runs its own behaviour
// in its place, which would put the injected text back (or, for a compaction, ask the
// model for a summary). So every hook answers the stripped form whatever its input. The
// hooks that only watch (`session.append`, `turn.start`) and `turn.step` hand Claude
// Code's own behaviour on as it comes, failures included.

// Attachment kinds that carry the conversation rather than Claude Code's own text. Every
// other kind is dropped, including kinds a later Claude Code adds: Claude Code's
// declarations say builds add and retire kinds, so a list of kinds to drop would let a new
// injection through.
const KEPT_ATTACHMENTS = new Set(["queued_command"]);

// The reason a compaction is refused with, which Claude Code logs.
const NOT_COMPACTED = "thalamus: this session's compaction belongs to the runner";

// A compaction marker as the module writes it after `/compact`, one line:
// `<thalamus-marker id="<id>" checkpoint="<n>"/>`. The id is the module's (a UUID), and the
// checkpoint the highest part number before the marker's cut.
const MARKER = /^<thalamus-marker id="[A-Za-z0-9._:-]+" checkpoint="[0-9]+"\/>$/;

// What `session.compact` answers. Only the module writes a `/compact` line Claude Code
// takes as its command: a person's is escaped and reaches the model as text. The module's
// line carries one marker, which Claude Code hands over as `instructions`. The marker is
// stored as the compaction's only message: no model call, no message of the history kept
// (the one answer a `--resume` reads back as it was), and the `toolUses` list Claude Code
// requires on every message. Anything else is refused, so Claude Code's own compaction,
// which would ask the model for a summary, never runs.
export function compact(e) {
  try {
    const instructions = e?.instructions;
    if (typeof instructions === "string" && MARKER.test(instructions)) {
      return { messages: [{ role: "user", text: instructions, toolUses: [] }] };
    }
  } catch {
    // An input this hook can't read is refused below.
  }
  return { skip: NOT_COMPACTED };
}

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

// Each run's model and effort. Before the module writes a run's prompt to Claude Code's
// stdin, it writes the run's selection to a file of the session's private folder, which
// the THALAMUS_RUN_SELECTION environment variable names:
//
//   {"prompts": [<uuid>, ...], "model": <full model id>, "effort"?: <named level>,
//    "resumes"?: true}
//
// `prompts` are the uuids the run's prompt and steers went to stdin under; Claude Code
// stores a prompt that starts a turn under its line's uuid, and a steer that comes after
// the running turn ended starts a turn of the run too. `effort` is absent when the run
// names none, and the effort Claude Code renders then stands. `resumes` says that this
// process was started to go on with the run's cut turn: Claude Code begins that turn
// without a prompt of the module's, as the first turn of the process.
//
// The hook learns which prompt started each turn by watching: Claude Code appends the
// prompt's row (`session.append`, through door "prompt") just before the turn starts
// (`turn.start`, which names the turn's id). On each model request of a main-loop turn
// (`turn.step`) it reads the file, and sets the model, and the effort when one is named,
// only when the file lists the prompt that started that turn, or the turn is the resumed
// one: never another run's. A step
// left alone goes out on the model Claude Code was launched with, so the selection is set
// on every step. A missing, unreadable or malformed file, or one for another run, leaves
// the request as Claude Code built it; the module's gateway then holds any request that
// doesn't carry its run's model and effort.

// The effort levels Claude Code 2.1.318 names; its `next()` refuses any other, a number
// included.
const EFFORTS = new Set(["low", "medium", "high", "xhigh", "max"]);

// How many turns' prompts are remembered: a few beyond the running one.
const TURNS_KEPT = 8;

// The uuid of the prompt Claude Code appended last as a turn's start, until that turn
// starts.
let startingPrompt;
// The prompt that started each recent main-loop turn, by the turn's id.
const turnPrompts = new Map();
// The first main-loop turn of this process, by its id.
let firstTurn;

// `session.append`: note the uuid of a prompt appended as a turn's start.
export function appended(e) {
  try {
    if (e?.door === "prompt" && e.message?.type === "user" && typeof e.uuid === "string" && e.uuid !== "") {
      startingPrompt = e.uuid;
    }
  } catch {
    // A row this hook can't read starts no turn it knows.
  }
}

// `turn.start`: the turn starting now was started by the prompt appended last, if any.
export function turnStarted(e) {
  try {
    if (e?.agentId !== undefined || typeof e?.turnId !== "string") return;
    const prompt = startingPrompt;
    startingPrompt = undefined;
    if (prompt === undefined) return;
    turnPrompts.set(e.turnId, prompt);
    while (turnPrompts.size > TURNS_KEPT) turnPrompts.delete(turnPrompts.keys().next().value);
  } catch {
    // A turn this hook can't read has no prompt it knows.
  }
}

// The uuid of the prompt that started the main-loop turn a `turn.step` belongs to, or
// `undefined` when the hook doesn't know it.
export function turnPrompt(e) {
  try {
    if (e?.agentId !== undefined || typeof e?.turnId !== "string") return undefined;
    return turnPrompts.get(e.turnId);
  } catch {
    return undefined;
  }
}

// Whether the model step `e` belongs to the first main-loop turn of this process.
export function inFirstTurn(e) {
  if (e?.agentId !== undefined || typeof e?.turnId !== "string") return false;
  firstTurn ??= e.turnId;
  return firstTurn === e.turnId;
}

// The step `e` with the run's model and effort from the selection file's `text`, when the
// file lists `prompt`, or `first` and the process resumes the run; `e` itself otherwise.
export function selected(e, text, prompt, first = false) {
  try {
    if (typeof text !== "string") return e;
    const selection = JSON.parse(text);
    const listed = Array.isArray(selection?.prompts) && selection.prompts.includes(prompt);
    if (!listed && !(first && selection?.resumes === true)) return e;
    const { model, effort } = selection;
    if (typeof model !== "string" || model.trim() === "") return e;
    if (effort === undefined) return { ...e, model };
    if (!EFFORTS.has(effort)) return e;
    return { ...e, model, effort };
  } catch {
    return e;
  }
}

export function register(on) {
  on("prompt.attachment", async ($, e, next) => attachment(e, next));

  // No context block reaches the model, and no instruction file stands behind one.
  on("prompt.context", () => ({ blocks: [], instructionFiles: [] }));

  on("prompt.compose", () => ({ sections: [] }));

  on("attribution.text", () => ({ text: "" }));

  // Compaction. Claude Code never compacts a hosted session by itself
  // (DISABLE_AUTO_COMPACT=1), so this hook fires only for a `/compact` line: the module's
  // marker, stored as `compact` says, and anything else refused.
  on("session.compact", ($, e) => compact(e));

  // The run's model and effort (see `selected` above).
  on("session.append", async ($, e, next) => {
    appended(e);
    return next(e);
  });

  on("turn.start", async ($, e, next) => {
    turnStarted(e);
    return next(e);
  });

  on("turn.step", async function* ($, e, next) {
    let sent = e;
    try {
      const prompt = turnPrompt(e);
      const first = inFirstTurn(e);
      if (prompt !== undefined || first) {
        const file = await $.env.get("THALAMUS_RUN_SELECTION");
        if (typeof file === "string" && file !== "") sent = selected(e, await $.fs.read(file), prompt, first);
      }
    } catch {
      sent = e;
    }
    return yield* next(sent);
  });
}
