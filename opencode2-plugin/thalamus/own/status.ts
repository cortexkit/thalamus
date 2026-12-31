export const words = {
  title: "CortexKit",
  away: "CortexKit isn't running. This chat works without it.",
  loading: "Checking CortexKit…",
  // A window knows a chat's numbers only once it has sent a request, also for a chat with a long past.
  notStarted: "CortexKit's numbers for this chat come with your next message.",
  noMemory: "Context and Memory Manager isn't installed or isn't running.",
  noChat: "Open a chat to use CortexKit.",
  noUI: "CortexKit's status and commands need Pi's terminal interface.",
  unknownOutcome: "The connection was lost. The outcome isn't known; the command wasn't repeated.",
  changedChat: "The chat changed. The command wasn't run.",
  unavailable: "This isn't possible right now.",
  unstatedEffect: "The preview doesn't describe what this command will do.",
  status: "Context status",
  flush: "Flush context",
  wrapup: "Summarize history",
  dream: "Run nightly work",
  go: "Go", cancel: "Cancel", close: "Esc to close", scroll: "↑/↓ to scroll",
  keepPrompt: "Number of newest messages to keep (blank for the default)",
  taskPrompt: "Task name (blank to check all due tasks)",
  badKeep: "Enter a whole number of messages to keep (zero or more).",
  summaries: "Summaries", wrapProgress: "Wrap-up", memories: "Memories", notes: "Notes", queue: "To remove",
  nightly: "Nightly work", last: "Last run", next: "Next run", running: "Running", failed: "Nightly failed",
  parts: "Prompt parts", queueSection: "Queue", pendingParts: "Parts", pendingTokens: "Tokens",
  native: "This app shortens the chat by itself",
  // Whoever used the earlier Magic Context plugin has it off.
  neverShortened: "This app doesn't shorten long chats by itself. That's turned off in its settings. When this one is full, use /compact.",
  writing: "writing…", waiting: "waits:",
  age: "Status age", ago: "ago", in: "in", recent: "just now", soon: "soon", of: "of",
  threshold: "summaries from", input: "used", window: "window", partsUnit: "parts", tokensUnit: "tokens",
  singularSummary: "summary", pluralSummaries: "summaries", warning: "⚠", warningFallback: "CortexKit reported a problem.",
  nightlyFallback: "Nightly work reported a problem.",
  separator: " · ", about: "~", arrow: " → ", seconds: "s", minutes: "m", hours: "h", days: "d",
  items: {
    system_prompt: "System prompt", tool_definitions: "Tool definitions", project_docs: "Project docs",
    user_profile: "User profile", memories: "Memories", summaries: "Summaries", conversation: "Conversation", tool_calls: "Tool calls",
  },
  reasons: {
    nothing_to_land: "There's nothing to flush.",
    within_keep: "The chat has no older messages outside the number you're keeping.",
    summary_running: "A summary is being written. Try again when it's finished.",
    thinking_hold: "This chat needs to keep its recent thinking before it can flush context.",
    queued_in_recent_tail: "The queued drops are still in the recent messages and can't be flushed yet.",
    not_managed: "CortexKit doesn't shorten this chat.",
    locked: "Nightly work is already running for this project.",
    not_scheduled: "That task isn't scheduled for this project.",
    no_safe_boundary: "There isn't a safe place to split off older messages.",
    not_ready: "The summarizer isn't ready yet.",
    preview_stale: "The preview changed. Check it again before running the command.",
    not_started: "Send a message in this chat first. Then try again.",
    no_memory: "Context and Memory Manager isn't installed or isn't running.",
    no_project: "This folder isn't a project, so it has no nightly work.",
  },
  outcomes: {
    scheduled: "CortexKit scheduled the change.",
    started: "Nightly work started.",
  },
} as const;

// What a person knows a part of CortexKit as.
const PARTS: Readonly<Record<string, string>> = { aft: "Agent Foundational Toolkit", "magic-context": "Context and Memory Manager" };
export const outdatedParts = (parts: readonly string[], app: string) =>
  `${parts.map((part) => PARTS[part] ?? part).join(" and ")} ${parts.length > 1 ? "are" : "is"} too old for your own ${app}. Update CortexKit to use ${parts.length > 1 ? "them" : "it"} here.`;

export type Tone = "text" | "accent" | "muted" | "warning" | "error";
export type Row = { label: string; value: string; tone: Tone; share?: number };
export type Section = { title: string; rows: Row[] };
export type StatusView = { rows: Row[]; sections: Section[]; line: Row };

type Members = Record<string, unknown>;
const object = (v: unknown): Members => v !== null && typeof v === "object" && !Array.isArray(v) ? v as Members : {};
const list = (v: unknown): unknown[] => Array.isArray(v) ? v : [];
const text = (v: unknown): string => typeof v === "string" ? v : "";
const number = (v: unknown): number | undefined => typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : undefined;
const lookup = (table: Readonly<Record<string, string>>, key: unknown) => Object.hasOwn(table, text(key)) ? table[text(key)] : undefined;
const count = (v: unknown): string => number(v)?.toLocaleString("en-US") ?? "";
const row = (label: string, value: string, tone: Tone = "text", share?: number): Row =>
  ({ label, value, tone, ...(share === undefined ? {} : { share }) });
const joined = (...parts: string[]) => parts.filter(Boolean).join(words.separator);
const tokens = (v: unknown): string => {
  const n = number(v);
  if (n === undefined) return "";
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${Math.round(n / 1_000)}K`;
  return String(n);
};
const percent = (share: number) => `${Math.round(share * 100)}%`;
function duration(ms: number): string {
  if (ms < 60_000) return `${Math.floor(ms / 1000)}${words.seconds}`;
  if (ms < 3_600_000) return `${Math.floor(ms / 60_000)}${words.minutes}`;
  if (ms < 86_400_000) return `${Math.floor(ms / 3_600_000)}${words.hours}`;
  return `${Math.floor(ms / 86_400_000)}${words.days}`;
}
function time(value: unknown, now: number): string {
  const ms = number(value);
  if (ms === undefined) return "";
  const delta = now - ms;
  if (delta >= 0) return delta < 60_000 ? words.recent : `${duration(delta)} ${words.ago}`;
  return delta > -60_000 ? words.soon : `${words.in} ${duration(-delta)}`;
}
function pair(left: string, right: string, separator: string): string {
  return left && right ? `${left}${separator}${right}` : left || right;
}
const progress = (done: unknown, total: unknown) => pair(count(done), count(total), "/");
const warning = (message: string) => row(words.warning, message, "warning");
const warnings = (values: unknown) => list(values).map((value) => {
  const { text: sentence, code } = object(value);
  return warning(text(sentence) || lookup(words.reasons, code) || words.warningFallback);
});

export function simpleStatus(message: string, tone: Tone = "muted"): StatusView {
  const line = row("", message, tone);
  return { rows: [line], sections: [], line };
}

export function buildStatus(reply: unknown, now: number): StatusView {
  const { status, reason, notices, app_compacts } = object(reply);
  const issues = warnings(notices);
  if (status === null || status === undefined) {
    if (reason === "no_memory" && app_compacts === false) issues.push(warning(words.neverShortened));
    const view = simpleStatus(reason === "not_started" ? words.notStarted : lookup(words.reasons, reason) ?? words.unavailable);
    return { ...view, rows: [...view.rows, ...issues], line: issues[0] ?? view.line };
  }

  const s = object(status);
  issues.unshift(...warnings(s.problems));
  const rows: Row[] = [];
  const sections: Section[] = [];
  const add = (label: string, value: string, tone?: Tone) => { if (value) rows.push(row(label, value, tone)); };
  const section = (title: string, details: Row[]) => {
    const known = details.filter(({ value }) => value !== "");
    if (known.length) sections.push({ title, rows: known });
  };
  const usage = object(s.usage);
  const used = number(usage.tokens);
  const window = number(usage.window);
  const off = s.manages === "nothing";
  if ((off || s.manages === "head") && app_compacts === false) issues.push(warning(words.neverShortened));
  const share = !off && used !== undefined && window ? used / window : undefined;
  rows.push(row(words.title, share === undefined ? "" : percent(share), "accent", share));
  let summaries = "";
  if (!off) {
    const limit = pair(tokens(used), tokens(window), ` ${words.of} `);
    const usageLine = used === undefined && limit ? `${limit} ${words.window}` : window === undefined && limit ? `${limit} ${words.input}` : limit;
    const threshold = s.manages === "head" ? "" : tokens(usage.threshold);
    add("", joined(usageLine, threshold && `${words.threshold} ${threshold}`), "muted");
    if (s.manages === "head") add("", app_compacts === false ? "" : words.native, "muted");
    else {
      const summary = object(s.summaries);
      summaries = count(summary.count);
      const waits = object(summary.waiting);
      const waiting = text(waits.text) || (text(waits.code) ? words.unavailable : "");
      add(words.summaries, joined(summaries, waiting ? `${words.waiting} ${waiting}` : summary.running === true ? words.writing : ""), waiting ? "warning" : "text");
      const wrap = object(summary.wrap_up);
      add(words.wrapProgress, progress(wrap.done, wrap.total));
    }
    const memories = object(s.memories);
    add(words.memories, pair(count(memories.in_prompt), count(memories.stored), ` ${words.of} `));
    add(words.notes, count(object(s.notes).open));
    const queue = object(s.queue);
    const queued = count(queue.parts);
    add(words.queue, joined(queued && `${queued} ${words.partsUnit}`, tokens(queue.tokens)));

    section(words.parts, list(s.parts).flatMap((part) => {
      const { item, tokens: size } = object(part);
      const n = number(size);
      const label = lookup(words.items, item) ?? text(item);
      if (!label || n === undefined) return [];
      const partShare = used ? n / used : undefined;
      return [row(label, joined(tokens(n), partShare === undefined ? "" : percent(partShare)), "text", partShare)];
    }));
    section(words.queueSection, [row(words.pendingParts, queued), row(words.pendingTokens, tokens(queue.tokens))]);

    const nightly = object(s.nightly);
    const task = object(nightly.running);
    const running = joined(text(task.task), progress(task.done, task.total));
    const failing = list(nightly.failing).map((failure) => {
      const { task, text: sentence } = object(failure);
      return row(words.warning, pair(text(task), text(sentence) || words.nightlyFallback, ": "), "warning");
    });
    add(words.nightly, running);
    issues.unshift(...failing);
    section(words.nightly, [row(words.last, time(nightly.last_run_ms, now)), row(words.next, time(nightly.next_run_ms, now)), row(words.running, running), ...failing]);
  }

  const stamp = number(s.as_of_ms);
  const age = stamp !== undefined && now - stamp >= 60_000 ? `${duration(now - stamp)} ${words.ago}` : "";
  add(words.age, age, "muted");
  rows.push(...issues);
  const line = issues[0] ?? row("", joined([words.title, rows[0].value].filter(Boolean).join(" "), summaries && `${summaries} ${summaries === "1" ? words.singularSummary : words.pluralSummaries}`), "accent");
  if (!age) return { rows, sections, line };
  const faded = (r: Row): Row => ({ ...r, tone: "muted" });
  return { rows: rows.map(faded), sections: sections.map((s) => ({ ...s, rows: s.rows.map(faded) })), line: faded({ ...line, value: joined(line.value, age) }) };
}

export type CommandView = { sentence: string; lines: Row[] };
export type PreviewView = CommandView & { version?: string; available: boolean };

function fact(value: unknown): Row[] {
  const f = object(value);
  const label = text(f.label);
  const n = number(f.value);
  let detail = text(f.text) || text(f.state);
  if (!detail && n !== undefined) {
    switch (f.unit) {
      case "count": detail = [count(n), text(f.noun)].filter(Boolean).join(" "); break;
      case "tokens": detail = `${tokens(n)} ${words.tokensUnit}`; break;
      case "duration": detail = duration(n); break;
      case "ratio": {
        const was = number(f.was);
        detail = pair(was === undefined ? "" : percent(was), percent(n), words.arrow);
        break;
      }
      default: detail = count(n);
    }
    if (f.approx === true) detail = words.about + detail;
  }
  return label && detail ? [row(label, detail)] : [];
}

export function reasonSentence(reason: unknown): string {
  return lookup(words.reasons, reason) ?? words.unavailable;
}

export function buildPreview(reply: unknown): PreviewView {
  const preview = object(reply);
  const version = text(preview.version) || undefined;
  const effect = text(preview.effect);
  const available = preview.available === true && version !== undefined && effect !== "";
  const sentence = text(preview.text) || (preview.available === true ? effect || words.unstatedEffect : reasonSentence(preview.reason));
  return { sentence, lines: [...list(preview.facts).flatMap(fact), ...fact(preview.figure)], version, available };
}

export function buildOutcome(reply: unknown): CommandView {
  const r = object(reply);
  return {
    sentence: text(r.text) || lookup(words.outcomes, r.outcome) || reasonSentence(r.outcome),
    lines: list(r.facts).flatMap(fact),
  };
}

export const commands = {
  "ctx-status": words.status, "ctx-flush": words.flush,
  "ctx-wrapup": words.wrapup, "ctx-dream": words.dream,
} as const;
export type CommandName = keyof typeof commands;
export type Command = { command: "flush" | "wrapup" | "dreamer_run_now" | "dreamer_run_all"; args: Record<string, unknown> };

export function commandArgs(name: Exclude<CommandName, "ctx-status">, input: string): Command | undefined {
  const arg = input.trim();
  if (name === "ctx-flush") return { command: "flush", args: {} };
  if (name === "ctx-dream") return arg ? { command: "dreamer_run_now", args: { task: arg } } : { command: "dreamer_run_all", args: {} };
  if (!arg) return { command: "wrapup", args: {} };
  if (!/^\d+$/.test(arg) || !Number.isSafeInteger(Number(arg))) return undefined;
  return { command: "wrapup", args: { messages_to_keep: Number(arg) } };
}
