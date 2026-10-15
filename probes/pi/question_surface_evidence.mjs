#!/usr/bin/env node
/**
 * Check real fake-provider requests and Pi's saved session JSONL, not the terminal
 * output as a proxy for history. The ordinary notice tool result is a positive
 * control in both channels; the UI-only marker must be absent from each.
 * Usage: node <this> CASE [CASE ...] after closing every measured Pi process.
 */
import fs from "node:fs";
import path from "node:path";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const labels = process.argv.slice(2);
if (!labels.length) throw new Error("Supply one or more finished case names");
let total = 0;
const check = (value, description) => { assert.ok(value, description); total++; };
const jsonl = file => fs.readFileSync(file, "utf8").trim().split("\n").filter(Boolean).map(s => JSON.parse(s));
const files = dir => fs.readdirSync(dir, { withFileTypes: true }).flatMap(e =>
  e.isDirectory() ? files(path.join(dir, e.name)) : [path.join(dir, e.name)]);
for (const label of labels) {
  check(/^[a-z0-9-]+$/.test(label), "safe case name");
  const root = path.join(here, ".question-surface-runtime", label);
  const read = name => JSON.parse(fs.readFileSync(path.join(root, name), "utf8"));
  check(read("version.json").stdout.trim() === "1.1.0", `${label}: pinned version`);
  check(read("exit.json").code === 0, `${label}: clean exit`);
  const launch = read("launch.json");
  check(launch.env.HOME === path.join(root, "home"), `${label}: private HOME`);
  check(launch.env.PI_CODING_AGENT_DIR === path.join(root, "agent"), `${label}: private agent`);
  check(launch.cwd === path.join(root, "work"), `${label}: private cwd`);
  const model = read("agent/models.json").providers.probe;
  check(/^http:\/\/127\.0\.0\.1:\d+\/v1$/.test(model.baseUrl), `${label}: fake loopback provider`);
  check(model.apiKey === "question-surface-dummy", `${label}: dummy key`);
  const log = jsonl(path.join(root, "extension.jsonl"));
  check(log[0].kind === "session_start" && log[0].hasUI === true, `${label}: fixture loaded (RPC also reports hasUI)`);
  const requests = jsonl(path.join(root, "requests.jsonl"));
  check(requests.length > 0, `${label}: nonempty provider evidence`);
  const modelText = JSON.stringify(requests.map(r => r.body.messages));
  const sessionFiles = files(path.join(root, "sessions")).filter(f => f.endsWith(".jsonl"));
  check(sessionFiles.length > 0, `${label}: saved session exists`);
  const transcript = sessionFiles.flatMap(jsonl);
  check(transcript.some(e => e.type === "message" && e.message?.role === "user"), `${label}: saved user positive control`);
  const sessionText = JSON.stringify(transcript);
  const answers = log.filter(e => e.kind === "question_answer");
  check(!log.some(e => e.kind === "question_error"), `${label}: no hidden hook errors`);
  check(log.filter(e => e.kind === "question_open").length === answers.length, `${label}: all questions resolved`);
  for (const [i, entry] of log.entries()) {
    if (entry.kind !== "question_open") continue;
    const end = log.findIndex((e, j) => j > i && e.kind === "question_answer");
    check(end > i, `${label}: answer follows question`);
    check(!log.slice(i + 1, end).some(e => e.kind === "execute" || e.kind === "agent_end"),
      `${label}: awaited question held tool execution and turn completion`);
  }
  for (const call of log.filter(e => e.kind === "tool_call")) {
    if (call.action !== "deny" && call.action !== "abort" && !call.action.includes("-abort") && !call.action.includes("-signal")) continue;
    check(!log.some(e => e.kind === "execute" && e.id === call.id), `${label}: ${call.action} did not execute`);
    if (call.action === "deny") {
      check(modelText.includes("PROBE_SPECIFIC_DENIAL"), `${label}: denial reached model`);
      check(sessionText.includes("PROBE_SPECIFIC_DENIAL"), `${label}: denial saved`);
      const nextId = `fixture_${Number(call.id.split("_")[1]) + 1}`;
      check(log.some(e => e.kind === "execute" && e.id === nextId && e.action === "control"), `${label}: sibling call still executed`);
    }
  }
  if (log.some(e => e.kind === "context_abort_called")) {
    check(!requests.some(r => {
      const newest = r.body.messages.filter(m => m.role === "user").at(-1);
      return JSON.stringify(newest?.content).includes("PROBE abort-context");
    }), `${label}: context abort fenced dispatch`);
  }
  const notice = log.some(e => e.kind === "notify_returned");
  if (notice) {
    check(modelText.includes("PROBE_EXECUTED:notice"), `${label}: model tool-result positive control`);
    check(sessionText.includes("PROBE_EXECUTED:notice"), `${label}: saved tool-result positive control`);
    check(!modelText.includes("PROBE_EPHEMERAL_NOTICE"), `${label}: notify absent from model messages`);
    check(!sessionText.includes("PROBE_EPHEMERAL_NOTICE"), `${label}: notify absent from saved session`);
  }
  console.log(JSON.stringify({ label, providerRequests: requests.length, sessionFiles: sessionFiles.length,
    executions: log.filter(e => e.kind === "execute").length,
    answers: answers.map(e => ({ action: e.action, defined: e.defined, answer: e.answer, signalAborted: e.signalAborted })),
    noticeHistory: notice ? { model: false, session: false, toolResultControl: true } : null }));
}
console.log(`Node ${process.version}: ${total} evidence checks passed across ${labels.length} cases`);
