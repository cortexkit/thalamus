// Inert shared command grammar. Parsing grants neither capability nor confirmation.
const tasks = new Set([
  "map-memories", "verify", "verify-broad", "curate", "compress-cues",
  "classify-memories", "retrospective", "maintain-docs", "evaluate-smart-notes",
  "review-user-memories", "promote-primers", "refresh-primers",
]);
const trim = (text) => text.replace(/^[\t\n\f\r ]+|[\t\n\f\r ]+$/g, "");
const words = (text) => text === "" ? [] : text.split(/[\t\n\f\r ]+/);

export function usage(host, name) {
  switch (name) {
    case "ctx-status": return host === "opencode" ? "/ctx-status [diagnostics]" : "/ctx-status";
    case "ctx-recomp": return "/ctx-recomp [<start>-<end> | --upgrade]";
    case "ctx-rescore": return "/ctx-rescore [--project | confirm <snapshot-id> | status | pause | resume | cancel | undo <job-id> [base] | undo <compartment-id> <revision-id|base>]";
    case "ctx-wrapup": return "/ctx-wrapup [messages_to_keep]";
    case "ctx-flush": return "/ctx-flush";
    case "ctx-dream": return "/ctx-dream [task]";
    case "ctx-embed": return "/ctx-embed [start|pause]";
    case "todos": return "/todos";
    default: return "unknown MC UI command";
  }
}

function positiveSafeInteger(raw) {
  if (!/^[0-9]+$/.test(raw)) return undefined;
  const number = Number(raw);
  return Number.isSafeInteger(number) && number > 0 ? number : undefined;
}

function parseStatus(host, args) {
  if (args === "") return { command: "status", diagnostics: false };
  if (host === "opencode" && /^[dD][iI][aA][gG][nN][oO][sS][tT][iI][cC][sS]$/.test(args)) {
    return { command: "status", diagnostics: true };
  }
}

function parseRecomp(args) {
  if (args === "") return { command: "recomp", plan: { mode: "full" } };
  if (args === "--upgrade") return { command: "recomp", plan: { mode: "upgrade_guidance" } };
  const match = /^([0-9]+)-([0-9]+)$/.exec(args);
  if (!match) return undefined;
  const start = positiveSafeInteger(match[1]);
  const end = positiveSafeInteger(match[2]);
  if (start !== undefined && end !== undefined && end >= start) {
    return { command: "recomp", plan: { mode: "range", range: { start, end } } };
  }
}

function parseRescore(args) {
  const tokens = words(args);
  let control;
  if (tokens.length === 0) control = { action: "preview", scope: "session" };
  else if (tokens.length === 1) {
    if (args === "--project") control = { action: "preview", scope: "project" };
    else if (["status", "pause", "resume", "cancel"].includes(args)) control = { action: args };
  } else if (tokens.length === 2 && tokens[0] === "confirm") {
    control = { action: "confirm", snapshot_id: tokens[1] };
  } else if ((tokens.length === 2 || tokens.length === 3) && tokens[0] === "undo") {
    control = { action: "undo", id: tokens[1], revision: tokens[2] ?? null };
  }
  if (control) return { command: "rescore", control };
}

function parseWrapup(args) {
  const count = args === "" ? 20 : positiveSafeInteger(args);
  if (count !== undefined) return { command: "wrapup", messages_to_keep: count };
}

function parseFlush(host, args) {
  if (host === "pi" || args === "") return { command: "flush" };
}

function parseDream(args) {
  if (args === "" || tasks.has(args)) return { command: "dream", task: args || null };
}

function parseEmbed(args) {
  if (["", "start", "pause"].includes(args)) return { command: "embed", action: args || "status" };
}

function parseTodos(host, _args) {
  if (host === "pi") return { command: "todos" };
}

// Names exclude the slash. Only ASCII whitespace is normalized, as in Rust.
export function parse(host, name, rawArgs) {
  if (host !== "opencode" && host !== "pi") throw new TypeError("unknown MC UI host");
  const args = trim(rawArgs);
  let command;
  switch (name) {
    case "ctx-status": command = parseStatus(host, args); break;
    case "ctx-recomp": command = parseRecomp(args); break;
    case "ctx-rescore": command = parseRescore(args); break;
    case "ctx-wrapup": command = parseWrapup(args); break;
    case "ctx-flush": command = parseFlush(host, args); break;
    case "ctx-dream": command = parseDream(args); break;
    case "ctx-embed": command = parseEmbed(args); break;
    case "todos": command = parseTodos(host, args); break;
  }
  return command ? { ok: command } : { usage: usage(host, name) };
}
