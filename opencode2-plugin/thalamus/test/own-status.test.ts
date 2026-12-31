import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { buildOutcome, buildPreview, buildStatus } from "../own/status.ts";
import type { Row, StatusView, Tone } from "../own/status.ts";
import { replies, statuses } from "./own-status-samples.ts";

const NOW = 1767020400000;
const r = (label: string, value: string, tone: Tone = "text", share?: number): Row =>
  ({ label, value, tone, ...(share === undefined ? {} : { share }) });
const title = (percentage: string, share?: number) => r("CortexKit", percentage, "accent", share);
const caption = (value: string) => r("", value, "muted");
const alert = (value: string) => r("⚠", value, "warning");
const counts = [r("Memories", "71 of 312"), r("Notes", "4")];
const time = [r("Last run", "5h ago"), r("Next run", "in 19h")];
const usage = [title("59%", .592), caption("118K of 200K · summaries from 130K")];
const parts = (total: 118400 | 171000) => ({ title: "Prompt parts", rows: [
  r("System prompt", total === 118400 ? "9K · 8%" : "9K · 5%", "text", 9200 / total),
  r("Tool definitions", total === 118400 ? "14K · 12%" : "14K · 8%", "text", 14100 / total),
  r("Project docs", total === 118400 ? "6K · 5%" : "6K · 4%", "text", 6100 / total),
  r("User profile", "900 · 1%", "text", 900 / total),
  r("Memories", total === 118400 ? "4K · 3%" : "4K · 2%", "text", 3900 / total),
  r("Summaries", total === 118400 ? "12K · 10%" : "12K · 7%", "text", 11800 / total),
  r("Conversation", total === 118400 ? "31K · 27%" : "31K · 18%", "text", 31400 / total),
  r("Tool calls", total === 118400 ? "41K · 35%" : "41K · 24%", "text", 41000 / total),
] });
const queue = (parts: string, tokens?: string) => ({ title: "Queue", rows: [r("Parts", parts), ...(tokens ? [r("Tokens", tokens)] : [])] });
const headParts = { ...parts(118400), rows: parts(118400).rows.filter(({ label }) => label !== "Summaries") };
const nightly = (...rows: Row[]) => ({ title: "Nightly work", rows });
const unknown = caption("This isn't possible right now.");
const failing = alert("curate: No model is chosen for nightly work.");
const problem = alert("New summaries wait for a model. The chat keeps growing until then.");
const normalLine = r("", "CortexKit 59% · 84 summaries", "accent");
const busy = [r("Summaries", "84 · writing…"), r("Wrap-up", "420/1,100"), ...counts];
const expected: Record<string, StatusView> = {
  "known-page-1": { rows: [unknown], sections: [], line: unknown },
  "known-page-last": { rows: [unknown], sections: [], line: unknown },
  "status-off": { rows: [title("")], sections: [], line: r("", "CortexKit", "accent") },
  "status-new-chat": {
    rows: [title(""), r("Summaries", "0"), ...counts, r("To remove", "0 parts · 0")],
    sections: [queue("0", "0"), nightly(...time)], line: r("", "CortexKit · 0 summaries", "accent"),
  },
  "status-memories-only": {
    rows: [title("59%", .592), caption("118K of 200K"), caption("This app shortens the chat by itself"), ...counts],
    sections: [headParts, nightly(...time)], line: r("", "CortexKit 59%", "accent"),
  },
  status: {
    rows: [...usage, r("Summaries", "84"), ...counts, r("To remove", "6 parts · 8K")],
    sections: [parts(118400), queue("6", "8K"), nightly(...time)], line: normalLine,
  },
  "status-busy": {
    rows: [...usage, ...busy, r("To remove", "0 parts · 0"), r("Nightly work", "verify · 12/40")],
    sections: [parts(118400), queue("0", "0"), nightly(...time, r("Running", "verify · 12/40"))], line: normalLine,
  },
  "status-unknown-numbers": {
    rows: [...usage, ...busy, r("To remove", "6 parts"), r("Nightly work", "keeper")],
    sections: [parts(118400), queue("6"), nightly(...time, r("Running", "keeper"))], line: normalLine,
  },
  "status-waiting": {
    rows: [title("86%", .855), caption("171K of 200K · summaries from 130K"),
      r("Summaries", "84 · waits: No model is available for summaries.", "warning"), ...counts, r("To remove", "6 parts · 8K"), failing, problem],
    sections: [parts(171000), queue("6", "8K"), nightly(time[0], failing)], line: failing,
  },
};

for (const [name, reply] of Object.entries(statuses)) {
  test(`app-window specimen: ${name}`, () => {
    const data = name.startsWith("known-page") ? reply : { status: reply };
    assert.deepEqual(buildStatus(data, NOW), expected[name]);
  });
}

test("unknown status fields don't remove known rows, and old numbers are visibly stale", () => {
  const view = buildStatus({ status: {
    future: true, manages: "context-next", as_of_ms: NOW - 120_000,
    usage: { tokens: 80, window: 100, threshold: null },
    notes: { open: null }, summaries: { count: null, wrap_up: { done: null, total: null } },
    parts: [{ item: "future_prompt_category", tokens: 20 }, { item: "memory", tokens: null }],
    problems: [{ code: "future_problem", text: "A new problem." }],
  }, notices: [{ code: "__proto__", text: "Tools wait for restart." }] }, NOW);
  assert.deepEqual(view, {
    rows: [r("CortexKit", "80%", "muted", .8), caption("80 of 100"), r("Status age", "2m ago", "muted"),
      r("⚠", "A new problem.", "muted"), r("⚠", "Tools wait for restart.", "muted")],
    sections: [{ title: "Prompt parts", rows: [r("future_prompt_category", "20 · 25%", "muted", .25)] }],
    line: r("⚠", "A new problem. · 2m ago", "muted"),
  });
});

test("the shipped app-independent files match in OpenCode and Pi", async () => {
  for (const file of ["status.ts", "window-state.ts", "link.ts"]) {
    assert.deepEqual(await readFile(new URL(`../own/${file}`, import.meta.url)),
      await readFile(new URL(`../../../pi-extension/thalamus/own/${file}`, import.meta.url)), file);
  }
});

const firstHead = "Shows this chat its project's memories and documents";
const summary = "Replaces the summarized messages with their summaries";
const wrap = "Older messages become summaries over one or more model runs; they leave the prompt at the next rebuild or with flush.";
const scheduled = "CortexKit scheduled the change.";
const started = "Nightly work started.";
const effect = (sentence: string, lines: string[]) => ({ sentence, lines });
const one = (action: string, ...lines: string[]) => effect(`${action} in one rebuild`, lines);
const keep = (state: string) => ["To summarize: 4 messages", "Raw history: ~400 tokens", "Stay raw: 20 messages", `Summarizer: ${state}`];
const drops = "Queued drops: 1 part";
const removes = "Drops remove: ~1K tokens";
const context = "Context after: 10% → 9%";
const same = "Context after: 10% → 10%";
const tiny = "Context after: 0% → 0%";
const memory = "Memory changes: 1 memory";
const replacement = "Summaries replace: ~200 tokens";
const rejected: Record<string, string> = {
  "dreamer-run-now-preview-locked": "Nightly work is already running for this project.",
  "flush-preview-not-managed": "CortexKit doesn't shorten this chat.",
  "flush-preview-nothing-to-land": "There's nothing to flush.",
  "flush-preview-queued-in-recent-tail": "The queued drops are still in the recent messages and can't be flushed yet.",
  "flush-preview-summary-running": "A summary is being written. Try again when it's finished.",
  "flush-preview-thinking-hold": "This chat needs to keep its recent thinking before it can flush context.",
  "wrapup-preview-unavailable": "The chat has no older messages outside the number you're keeping.",
};
const commands: Record<string, { sentence: string; lines: string[] }> = {
  "dreamer-run-now-preview": effect('Runs the task "Classify memories" for this project now; it counts as the task\'s scheduled run.', ["Failures in a row: 0"]),
  "dreamer-run-now-run": effect(started, ["Dreamer run: 2"]),
  "flush-preview-available": one("Lands queued drops", drops, removes, "Rewrites once: ~1K tokens", context),
  "flush-preview-first-head-and-drops": one(`${firstHead}, and lands queued drops`, "Memory changes: 2 memories", drops, removes, "Rewrites once: ~1K tokens", context),
  "flush-preview-first-head": one(firstHead, "Memory changes: 2 memories", "Rewrites once: ~1K tokens", same),
  "flush-preview-memory-changes-and-drops": one("Shows the changed memories and lands queued drops", memory, drops, removes, "Rewrites once: ~1K tokens", context),
  "flush-preview-memory-changes": one("Shows the changed memories", memory, "Rewrites once: ~1K tokens", same),
  "flush-preview-new-summaries-and-memory": one(`${summary} and shows the changed memories`, memory, replacement, "Rewrites once: ~421 tokens", tiny),
  "flush-preview-new-summaries-memory-and-drops": one(`${summary}, shows the changed memories and lands queued drops`, memory, replacement,
    drops, "Drops remove: ~94 tokens", "Rewrites once: ~421 tokens", tiny),
  "flush-preview-new-summaries": one(summary, replacement, "Rewrites once: ~421 tokens", tiny),
  "flush-run": effect(scheduled, ["Parts dropped: 1 part", "Tokens removed: ~1K tokens", "Prompt after: ~9K tokens"]),
  "wrapup-preview-available": effect(wrap, keep("ready")),
  "wrapup-preview-building": effect(wrap, keep("building")),
  "wrapup-preview-paused-account-wait": effect(wrap, [...keep("paused"), "Waits for: 1m"]),
  "wrapup-preview-paused-failed-run": effect(wrap, keep("paused")),
  "wrapup-run-no-safe-boundary": effect("There isn't a safe place to split off older messages.", []),
  "wrapup-run-not-ready": effect("The summarizer isn't ready yet.", []),
  "wrapup-run": effect(scheduled, keep("ready")),
  "run-all/preview": effect("Checks 2 nightly tasks for work and runs them as scheduled using the models chosen for nightly work.",
    ["Classify memories: ready", "Shorten memory cues: ready"]),
  "run-all/run-started": effect(started, []),
};

for (const [name, reply] of Object.entries(replies)) {
  test(`user-command specimen: ${name}`, () => {
    let view;
    if (name.includes("preview")) {
      view = buildPreview(reply);
      assert.equal(view.available, !(name in rejected));
      assert.equal(view.version, (reply as { version: string }).version);
    } else view = buildOutcome(reply);
    assert.ok(view.lines.every(({ tone, share }) => tone === "text" && share === undefined));
    const expected = name in rejected ? effect(rejected[name], []) : commands[name];
    assert.deepEqual(effect(view.sentence, view.lines.map(({ label, value }) => `${label}: ${value}`)), expected);
  });
}

test("an unknown preview reason has a fallback, and new facts don't hide known facts", () => {
  const view = buildPreview({ available: false, reason: "__proto__", extra: false,
    facts: [{ label: "New fact", unit: "future", value: 3 }, { label: "Unknown number", unit: "count", value: null },
      { label: "Old fact", unit: "count", value: 1 }],
  });
  assert.deepEqual(view, { version: undefined, available: false, sentence: "This isn't possible right now.", lines: [r("New fact", "3"), r("Old fact", "1")] });
});

test("the panel says when nobody shortens the chat", () => {
  const line = "This app doesn't shorten long chats by itself. That's turned off in its settings. When this one is full, use /compact.";
  const shown = (manages: string, app_compacts?: boolean) =>
    buildStatus({ status: { manages, usage: { tokens: 1, window: 2 } }, notices: [], app_compacts }, NOW).rows.map(({ value }) => value);
  for (const manages of ["head", "nothing"]) {
    assert.ok(shown(manages, false).includes(line), manages);
    assert.ok(!shown(manages, true).includes(line), manages);
    assert.ok(!shown(manages).includes(line), "not known");
  }
  assert.ok(!shown("context", false).includes(line), "Context and Memory Manager shortens it");
  const without = (reason: string) => buildStatus({ status: null, reason, notices: [], app_compacts: false }, NOW).rows.map(({ value }) => value);
  assert.ok(without("no_memory").includes(line), "Context and Memory Manager isn't installed");
  assert.ok(!without("not_started").includes(line), "it isn't known yet who shortens the chat");
  assert.ok(!shown("head", false).includes("This app shortens the chat by itself"));
});
