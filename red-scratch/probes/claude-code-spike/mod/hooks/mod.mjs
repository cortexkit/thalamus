// Observation and compaction-control mod for the Claude Code 2.1.318 spike.
//
// Claude Code loads this file as the plugin's "hooks module" (hooks.json names
// it under `modules`). Every hook has the shape ($, e, next): `$` is the
// engine interface, `e` the event's input, and `next(e)` continues to the
// engine's own behaviour. Claude Code reads this source before loading it and
// refuses some forms: `$` may only be used as `$.noun.method(...)` inside a
// hook (never passed to a helper), and environment variable names must be
// string literals. That is why the same few lines repeat in every hook.
//
// What it does:
// * writes one JSON file per observed event to the folder named by the
//   CCSPIKE_OUT environment variable, numbered in the order the events ran;
// * on every model request of a turn (`turn.step`) also writes the
//   conversation as the engine holds it in Messages API form
//   (`$.session.messages({ as: "api" })`), to compare with the wire;
// * answers `session.compact` according to CCSPIKE_COMPACT:
//     observe (default)  let Claude Code compact natively, record before/after
//     own                answer with a summary of our own plus the last
//                        messages, so Claude Code makes no summary request
//     own-built          like own, but the kept messages are rebuilt from
//                        their role, text and tool blocks; each message the
//                        engine hands the hook carries a `handle` (an opaque
//                        token naming the engine's own stored message), and
//                        this mode leaves it out, so Claude Code stores the
//                        kept messages as new ones instead of reusing its own
//     trim               pass only the messages after the cut down to the
//                        native compaction (so it summarises less)
//     skip               veto the compaction
//     throw              throw, to see whether Claude Code fails open
//   CCSPIKE_KEEP is how many trailing messages "own" keeps (default 2); the
//   cut is moved back to the nearest user message that holds no tool results
//   (a prompt), so no tool call is separated from its result.
// * when CCSPIKE_PLUGIN_COMPACT is "1" and a turn's answer contains
//   COMPACT-ME, asks Claude Code to compact from turn.complete
//   (`$.session.compact`), to see whether a plugin can start a compaction;
// * records what Claude Code injects on its own (system prompt sections,
//   first-message context blocks, per-request attachments such as the
//   environment block) and, when CCSPIKE_SURFACE is "strip", removes them;
// * when CCSPIKE_STEP_RULES holds a JSON list of rules
//   `{ turn, index, model?, effort? }`, sends the main loop's step `index`
//   (from 0) of its `turn`-th turn (from 1) with that model and effort
//   (`next({ ...e, model, effort })`); every other step goes as the engine
//   resolved it. The turn.step file records both what the hook received and
//   what it sent.

let seq = 0;
let outDir;
let mainTurns = 0;

function clip(value, n) {
  const s = typeof value === "string" ? value : JSON.stringify(value);
  if (s === undefined) return s;
  return s.length > n ? `${s.slice(0, n)}…(${s.length} chars)` : s;
}

function fileName(event) {
  seq += 1;
  return `${String(seq).padStart(4, "0")}-${event}.json`;
}

function cutIndex(messages, keep) {
  let cut = Math.max(0, messages.length - keep);
  if (cut >= messages.length) return messages.length;  // keep nothing: the summary alone
  while (cut > 0) {
    const m = messages[cut];
    if (m.role === "user" && !(m.toolResults && m.toolResults.length > 0)) break;
    cut -= 1;
  }
  return cut;
}

function rebuilt(m) {
  return { role: m.role, text: m.text, toolUses: m.toolUses, toolResults: m.toolResults };
}

export function register(on) {
  on("session.start", async ($, e, next) => {
    outDir = await $.env.get("CCSPIKE_OUT");
    const id = await $.session.id();
    if (outDir) await $.fs.write(`${outDir}/${fileName("session.start")}`, JSON.stringify({ e, id }, null, 1));
    $.ui.log(`CCSPIKE session.start ${id}`, { to: "debug" });
    return next(e);
  });

  on("session.append", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const stored = await next(e);
    if (outDir) await $.fs.write(`${outDir}/${fileName("session.append")}`, JSON.stringify({ e, stored }, null, 1));
    $.ui.log(`CCSPIKE session.append door=${e.door} uuid=${e.uuid} type=${e.message && e.message.type}`, { to: "debug" });
    return stored;
  });

  on("turn.start", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    if (e.agentId === undefined) mainTurns += 1;
    const r = await next(e);
    if (outDir) await $.fs.write(`${outDir}/${fileName("turn.start")}`, JSON.stringify({ e, r }, null, 1));
    return r;
  });

  on("turn.step", async function* ($, e, next) {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const api = await $.session.messages({ as: "api" });
    const rows = await $.session.messages();
    const usage = await $.session.usage();
    const rulesText = await $.env.get("CCSPIKE_STEP_RULES");
    let sent = e;
    if (rulesText && e.agentId === undefined) {
      const rule = JSON.parse(rulesText).find((r) => r.turn === mainTurns && r.index === e.index);
      if (rule) {
        sent = { ...e };
        if (rule.model !== undefined) sent.model = rule.model;
        if (rule.effort !== undefined) sent.effort = rule.effort;
      }
    }
    const name = fileName("turn.step");
    if (outDir) {
      await $.fs.write(`${outDir}/${name}`,
        JSON.stringify({ e, sent, turn: mainTurns, api, rows, usage }, null, 1));
    }
    $.ui.log(`CCSPIKE turn.step turn=${mainTurns} index=${e.index} model=${e.model} effort=${e.effort} ` +
      `sent.model=${sent.model} sent.effort=${sent.effort} messageCount=${e.messageCount} api=${api.length}`,
      { to: "debug" });
    const result = yield* next(sent);
    if (outDir) {
      await $.fs.write(`${outDir}/${fileName("turn.step-result")}`,
        JSON.stringify({ e, sent, turn: mainTurns, result }, null, 1));
    }
    return result;
  });

  on("turn.complete", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const r = await next(e);
    if (outDir) await $.fs.write(`${outDir}/${fileName("turn.complete")}`, JSON.stringify({ e, r }, null, 1));
    const wanted = (await $.env.get("CCSPIKE_PLUGIN_COMPACT")) === "1";
    if (wanted && typeof e.answer === "string" && e.answer.includes("COMPACT-ME")) {
      // Not awaited: the compaction runs between turns, after this hook returns.
      $.session.compact({ instructions: "requested by the spike mod" }).then(
        async (res) => {
          if (outDir) await $.fs.write(`${outDir}/${fileName("plugin-compact-ok")}`, JSON.stringify({ res }, null, 1));
        },
        async (err) => {
          if (outDir) await $.fs.write(`${outDir}/${fileName("plugin-compact-error")}`, JSON.stringify({ err: String(err) }, null, 1));
        });
    }
    return r;
  });

  on("prompt.compose", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const r = await next(e);
    const strip = (await $.env.get("CCSPIKE_SURFACE")) === "strip";
    const out = strip ? { ...r, sections: [] } : r;
    if (outDir) await $.fs.write(`${outDir}/${fileName("prompt.compose")}`, JSON.stringify({ e, r, out }, null, 1));
    return out;
  });

  on("prompt.context", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const r = await next(e);
    const strip = (await $.env.get("CCSPIKE_SURFACE")) === "strip";
    const out = strip ? { ...r, blocks: [] } : r;
    if (outDir) await $.fs.write(`${outDir}/${fileName("prompt.context")}`, JSON.stringify({ e, r, out }, null, 1));
    return out;
  });

  on("prompt.attachment", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const r = await next(e);
    const strip = (await $.env.get("CCSPIKE_SURFACE")) === "strip";
    const out = strip ? { ...r, text: null } : r;
    if (outDir) await $.fs.write(`${outDir}/${fileName("prompt.attachment")}`, JSON.stringify({ e, r, out }, null, 1));
    return out;
  });

  on("session.compact", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    const mode = (await $.env.get("CCSPIKE_COMPACT")) || "observe";
    const keep = Number((await $.env.get("CCSPIKE_KEEP")) || "2");
    const cut = cutIndex(e.messages, keep);
    if (outDir) {
      await $.fs.write(`${outDir}/${fileName("session.compact-input")}`,
        JSON.stringify({ mode, keep, cut, e }, null, 1));
    }
    $.ui.log(`CCSPIKE session.compact trigger=${e.trigger} mode=${mode} messages=${e.messages.length} cut=${cut}`,
      { to: "debug" });
    if (mode === "throw") throw new Error("ccspike: the compaction hook threw on purpose");
    if (mode === "skip") return { skip: "ccspike: compaction skipped on purpose" };
    let result;
    if (mode === "own" || mode === "own-built") {
      const summary = {
        role: "user",
        text: `<summary>ccspike summary written by the mod in place of ${cut} earlier messages</summary>`,
        toolUses: [],
      };
      const kept = e.messages.slice(cut).map((m) => (mode === "own" ? m : rebuilt(m)));
      result = { messages: [summary, ...kept] };
    } else if (mode === "trim") {
      result = await next({ ...e, messages: e.messages.slice(cut) });
    } else {
      result = await next(e);
    }
    if (outDir) await $.fs.write(`${outDir}/${fileName("session.compact-result")}`, JSON.stringify({ mode, result }, null, 1));
    $.ui.log(`CCSPIKE session.compact result ${clip(result, 300)}`, { to: "debug" });
    return result;
  });

  on("session.end", async ($, e, next) => {
    if (outDir === undefined) outDir = await $.env.get("CCSPIKE_OUT");
    if (outDir) await $.fs.write(`${outDir}/${fileName("session.end")}`, JSON.stringify({ e }, null, 1));
    return next(e);
  });
}
