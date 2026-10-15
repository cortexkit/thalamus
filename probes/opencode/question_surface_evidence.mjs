#!/usr/bin/env node
// Checks fake-provider evidence against both model requests and the actual saved
// OpenCode SQLite history. Ordinary tool results are positive history controls.
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";

const runtime = path.join(path.dirname(fileURLToPath(import.meta.url)), ".question-surface-runtime");
let total = 0;
for (const label of process.argv.slice(2)) {
  assert.match(label, /^[a-z0-9-]+$/);
  const root = path.join(runtime, label);
  const load = file => JSON.parse(fs.readFileSync(path.join(root, file), "utf8"));
  const lines = file => fs.readFileSync(path.join(root, file), "utf8").trim().split("\n").map(JSON.parse);
  const check = (value, name) => { assert.ok(value, label + ": " + name); total++; };
  const launch = load("launch.json"), config = load("opencode.json"), plugin = lines("plugin.jsonl");
  check(launch.version === "1.18.35", "pinned native version");
  check(new URL(launch.base).hostname === "127.0.0.1" && new URL(launch.base).port !== "9999", "private server port");
  for (const key of ["HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "TMPDIR"])
    check(launch.env[key].startsWith(root + path.sep), "private " + key);
  check(launch.cwd.startsWith(root + path.sep), "private cwd");
  check(JSON.stringify(config.enabled_providers) === '["probe"]' && config.provider.probe.options.apiKey === "question-surface-dummy", "only dummy provider enabled");
  check(new URL(config.provider.probe.options.baseURL).hostname === "127.0.0.1", "provider loopback");
  check(plugin.some(e => e.kind === "loaded" && e.value.ask === "undefined" && e.value.question === "undefined"), "observed server plugin has no ask or question property");
  check(plugin.some(e => e.kind === "start" && e.value.keys.includes("ask")), "tool context has ask");
  check(!plugin.some(e => e.kind === "permission.hook"), "legacy hook not invoked");
  const requests = lines("requests.jsonl");
  check(requests.length >= 2, "nonempty provider requests");
  const wire = JSON.stringify(requests.map(r => r.body.messages));
  const db = new DatabaseSync(path.join(root, "data/opencode/opencode.db"), { readOnly: true });
  const tables = {};
  for (const table of ["message", "part", "session_message", "session_input", "session_context_epoch", "event"]) {
    tables[table] = db.prepare(`SELECT * FROM ${table}`).all();
  }
  db.close();
  check(tables.message.length > 0 && tables.part.length > 0, "actual saved messages and parts exist");
  const history = JSON.stringify(tables);
  const presence = {};
  for (const sentinel of ["PROBE_EPHEMERAL_TOAST", "PROBE_HISTORY_CONTROL:toast", "PROBE_DRAFT_TEXT", "reviewed offline"]) {
    presence[sentinel] = { model: wire.includes(sentinel), tables: Object.fromEntries(Object.entries(tables)
      .map(([name, rows]) => [name, JSON.stringify(rows).includes(sentinel)])) };
  }
  if (plugin.some(e => e.kind === "toast")) {
    check(plugin.some(e => e.kind === "executed" && e.value.mode === "toast"), "toast tool really executed");
    check(fs.readFileSync(path.join(root, "events.sse"), "utf8").includes("PROBE_EPHEMERAL_TOAST"), "toast emitted on actual event stream");
    check(wire.includes("PROBE_HISTORY_CONTROL:toast"), "positive tool-result control in model requests");
    check(JSON.stringify(tables.part).includes("PROBE_HISTORY_CONTROL:toast"), "positive tool-result control in saved parts");
    check(!wire.includes("PROBE_EPHEMERAL_TOAST"), "toast absent from model requests");
    check(!history.includes("PROBE_EPHEMERAL_TOAST"), "toast absent from all inspected saved conversation tables");
  }
  if (fs.existsSync(path.join(root, "tui.jsonl"))) {
    const tui = lines("tui.jsonl");
    check(tui.some(e => e.kind === "loaded" && e.value.version === "1.18.35"), "actual TUI plugin loaded");
    if (label === "tui-dialogs") {
      for (const [mode, value] of [["confirm", true], ["confirm", false], ["prompt", "reviewed offline"], ["select", "once"], ["select", "reject"]])
        check(tui.some(e => e.kind === "answer" && e.value.mode === mode && e.value.value === value), `${mode} callback ${value}`);
      for (const mode of ["confirm", "prompt", "select"])
        check(tui.filter(e => e.kind === "close" && e.value === mode).length > tui.filter(e => e.kind === "answer" && e.value.mode === mode).length,
          `${mode} Escape closed without answer callback`);
      const answers = plugin.filter(e => e.kind === "event" && e.value.type === "question.replied").map(e => e.value.properties.answers);
      for (const answer of ["Approve", "Deny", "reviewed in harness"])
        check(JSON.stringify(answers).includes(answer), "native question returned " + answer);
      check(plugin.some(e => e.kind === "event" && e.value.type === "question.rejected"), "native question dismissal event");
      check(!wire.includes("reviewed offline") && !history.includes("reviewed offline"), "custom dialog answer not automatically conversation history");
      const submittedDraft = requests.some(r => r.body.messages?.some(m => m.role === "user" && JSON.stringify(m.content).includes("PROBE_DRAFT_TEXT")));
      check(submittedDraft ? history.includes("PROBE_DRAFT_TEXT") : !wire.includes("PROBE_DRAFT_TEXT") && !history.includes("PROBE_DRAFT_TEXT"),
        submittedDraft ? "submitted draft enters saved history" : "unsubmitted draft not conversation history");
    }
  }
  if (fs.existsSync(path.join(root, "operator-after.json"))) {
    const before = load("operator-before.json"), after = load("operator-after.json");
    const pid = text => text.match(/^opencode\s+(\d+)/m)?.[1];
    check(pid(before) && pid(before) === pid(after), "protected port 9999 listener PID unchanged");
  }
  console.log(JSON.stringify({ label, modelRequests: requests.length, tableRows: Object.fromEntries(Object.entries(tables).map(([k, v]) => [k, v.length])), presence }));
}
console.log(JSON.stringify({ node: process.version, checks: total, result: "passed" }));
