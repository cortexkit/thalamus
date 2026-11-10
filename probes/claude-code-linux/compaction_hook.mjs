// The compaction probe's `session.compact` hook, spliced into a copy of Thalamus's own mod
// (`claude-code-plugin/thalamus/hooks/thalamus.mjs`) by `compaction_probe.py`. The copy
// keeps every hook of the real mod (the stripping of Claude Code's injections, the run's
// model and effort) and loses only the one line that refuses every compaction; this file
// stands in that line's place, inside `register(on)`, and its helper functions are
// appended after the module's own. So the probe measures compaction with exactly the
// requests our mod shapes.
//
// What the hook answers is chosen by the CCPROBE_COMPACT environment variable:
//
//   marker              the runner's planned answer: when `instructions` is a Thalamus
//                       marker (`<thalamus-marker id="…" checkpoint="…"/>`), the marker as
//                       the one summary message, nothing kept, no model call; `{ skip }`
//                       for anything else and on any error
//   keep-handles:N      the marker, then the last N messages as Claude Code handed them
//                       (with their `handle`); the cut moves back to the nearest prompt, so
//                       no tool call is parted from its result
//   keep-built:N        the same messages rebuilt from role, text and tool blocks, without
//                       the handle
//   handle-only:N       the same messages as `{ handle }` alone
//   keep-handles-edited:N  the same messages with their handles, each text changed
//   native              `next(e)`: Claude Code's own compaction, with a model request
//   skip                `{ skip }`
//   throw               throws
//   empty-object        `{}`
//   messages-empty      `{ messages: [] }`
//   messages-string     `{ messages: "<marker>" }`
//   no-tooluses         the marker message without its `toolUses` list
//   assistant-summary   the marker as an assistant message
//   bad-handle          the marker, then a message naming a handle Claude Code never issued
//   string              the marker text itself, not an object
//   undefined           nothing
//
// Every call is written to CCPROBE_OUT as `compact-<n>.json`: the mode, what the hook got
// (in full when CCPROBE_RECORD is "full", otherwise counts and the first and last message),
// what it answered, and how long it took. When CCPROBE_PLUGIN_COMPACT is "1", the first
// turn that completes asks Claude Code to compact (`$.session.compact`), and the outcome
// is written to `plugin-compact.json`.
  on("session.compact", async ($, e, next) => {
    const out = await $.env.get("CCPROBE_OUT");
    const mode = (await $.env.get("CCPROBE_COMPACT")) || "marker";
    const full = (await $.env.get("CCPROBE_RECORD")) === "full";
    const started = Date.now();
    probeCompactions += 1;
    const n = probeCompactions;
    let answer;
    let failure;
    try {
      answer = mode === "native" ? await next(e) : probeAnswer(mode, e);
    } catch (error) {
      failure = String((error && error.stack) || error);
    }
    if (out) {
      await $.fs.write(`${out}/compact-${String(n).padStart(3, "0")}.json`, JSON.stringify({
        mode, ms: Date.now() - started, input: full ? e : probeBrief(e), answer: probeBriefAnswer(answer), failure,
      }, null, 1));
    }
    if (failure !== undefined) throw new Error(failure);
    return answer;
  });

  on("turn.complete", async ($, e, next) => {
    const r = await next(e);
    const wanted = (await $.env.get("CCPROBE_PLUGIN_COMPACT")) === "1";
    if (wanted && !probePluginCompactTried) {
      probePluginCompactTried = true;
      const out = await $.env.get("CCPROBE_OUT");
      // Not awaited: a compaction runs between turns, after this hook returns.
      $.session.compact({ instructions: '<thalamus-marker id="plugin" checkpoint="1"/>' }).then(
        async (res) => {
          if (out) await $.fs.write(`${out}/plugin-compact.json`, JSON.stringify({ resolved: res }, null, 1));
        },
        async (err) => {
          if (out) await $.fs.write(`${out}/plugin-compact.json`, JSON.stringify({ rejected: String(err) }, null, 1));
        });
    }
    return r;
  });
// END OF HOOKS
let probeCompactions = 0;
let probePluginCompactTried = false;

const PROBE_MARKER = /^<thalamus-marker id="[^"]*" checkpoint="[0-9]+"\/>$/;
const PROBE_FIXED_MARKER = '<thalamus-marker id="probe" checkpoint="0"/>';

function probeMarkerMessage(e) {
  return { role: "user", text: e.instructions, toolUses: [] };
}

function probeCut(messages, keep) {
  let cut = Math.max(0, messages.length - keep);
  while (cut > 0 && cut < messages.length) {
    const m = messages[cut];
    if (m.role === "user" && !(m.toolResults && m.toolResults.length > 0)) break;
    cut -= 1;
  }
  return cut;
}

function probeAnswer(mode, e) {
  const [name, count] = mode.split(":");
  const keep = Number(count || "0");
  if (name === "marker") {
    try {
      if (typeof e?.instructions === "string" && PROBE_MARKER.test(e.instructions)) {
        return { messages: [probeMarkerMessage(e)] };
      }
    } catch {
      // Refused below.
    }
    return { skip: NOT_COMPACTED };
  }
  if (name === "keep-handles" || name === "keep-built" || name === "handle-only" || name === "keep-handles-edited") {
    const kept = e.messages.slice(probeCut(e.messages, keep));
    const shaped = kept.map((m) => name === "keep-handles" ? m
      : name === "handle-only" ? { handle: m.handle }
      : name === "keep-handles-edited" ? { ...m, text: m.text ? `EDITED ${m.text}` : m.text }
      : { role: m.role, text: m.text, toolUses: m.toolUses, toolResults: m.toolResults });
    return { messages: [probeMarkerMessage(e), ...shaped] };
  }
  if (name === "skip") return { skip: "probe: compaction skipped on purpose" };
  if (name === "throw") throw new Error("probe: the compaction hook threw on purpose");
  if (name === "empty-object") return {};
  if (name === "messages-empty") return { messages: [] };
  if (name === "messages-string") return { messages: PROBE_FIXED_MARKER };
  if (name === "no-tooluses") return { messages: [{ role: "user", text: e.instructions }] };
  if (name === "assistant-summary") return { messages: [{ role: "assistant", text: e.instructions, toolUses: [] }] };
  if (name === "bad-handle") {
    return { messages: [probeMarkerMessage(e), { role: "user", text: "kept?", toolUses: [], handle: "no-such-handle" }] };
  }
  if (name === "string") return PROBE_FIXED_MARKER;
  if (name === "undefined") return undefined;
  throw new Error(`probe: unknown mode ${mode}`);
}

function probeBriefMessage(m) {
  if (m === undefined || m === null || typeof m !== "object") return m;
  return {
    role: m.role, handle: m.handle,
    text: typeof m.text === "string" && m.text.length > 300 ? `${m.text.slice(0, 300)}…(${m.text.length} chars)` : m.text,
    toolUses: Array.isArray(m.toolUses) ? m.toolUses.length : m.toolUses,
    toolResults: Array.isArray(m.toolResults) ? m.toolResults.length : m.toolResults,
  };
}

function probeBrief(e) {
  const messages = Array.isArray(e?.messages) ? e.messages : [];
  return {
    keys: Object.keys(e || {}), trigger: e?.trigger, agentId: e?.agentId, instructions: e?.instructions,
    count: messages.length, first: probeBriefMessage(messages[0]), last: probeBriefMessage(messages[messages.length - 1]),
  };
}

function probeBriefAnswer(answer) {
  if (answer === undefined || answer === null || typeof answer !== "object") return { value: answer };
  if (!Array.isArray(answer.messages)) return answer;
  return { ...answer, messages: answer.messages.length > 6
    ? [...answer.messages.slice(0, 3).map(probeBriefMessage), `…${answer.messages.length - 6} more…`,
       ...answer.messages.slice(-3).map(probeBriefMessage)]
    : answer.messages.map(probeBriefMessage) };
}
