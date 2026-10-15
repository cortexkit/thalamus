#!/usr/bin/env node
// Measures server-only waits, replies, cancellation and history using a fake
// provider. API replies below are controls, not a claim of headless human input.
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), ".question-surface-runtime", process.argv[2]);
const launch = JSON.parse(fs.readFileSync(path.join(root, "launch.json"), "utf8"));
assert.equal(launch.version, "1.18.35");
assert.notEqual(new URL(launch.base).port, "9999");
let checks = 0;
const check = (condition, name) => { assert.ok(condition, name); checks++; console.log("passed: " + name); };
const log = () => fs.readFileSync(path.join(root, "plugin.jsonl"), "utf8").trim().split("\n").map(JSON.parse);
async function api(method, route, body) {
  const response = await fetch(launch.base + route, { method, headers: { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(20000) });
  const raw = await response.text();
  let data; try { data = JSON.parse(raw); } catch { data = raw; }
  fs.appendFileSync(path.join(root, "checks-api.jsonl"), JSON.stringify({ time: Date.now(), method, route, body, status: response.status, data }) + "\n");
  assert.ok(response.ok, route + ": " + raw);
  return data;
}
async function until(name, test) {
  const end = Date.now() + 20000;
  while (Date.now() < end) {
    const value = await test();
    if (value) return value;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error("Timed out: " + name);
}
const prompt = mode => api("POST", `/session/${launch.sessionID}/prompt_async`, {
  parts: [{ type: "text", text: "PROBE=" + mode }], model: { providerID: "probe", modelID: "probe" },
});
const idle = () => until("idle", async () => !(await api("GET", "/session/status"))[launch.sessionID]);
const pending = () => until("permission", async () => (await api("GET", "/permission")).find(p => p.sessionID === launch.sessionID));
const reply = (id, value) => api("POST", `/permission/${id}/reply`, { reply: value });
const completed = mode => until("completed " + mode, async () => (await api("GET", `/session/${launch.sessionID}/message`))
  .flatMap(m => m.parts).find(p => p.type === "tool" && p.state.status === "completed" && p.state.input?.mode === mode));

await prompt("permission");
const first = await pending();
await new Promise(resolve => setTimeout(resolve, 1500));
check((await api("GET", "/permission")).some(p => p.id === first.id), "server-only ask remains pending without a TUI");
check(!log().some(e => e.kind === "answer" || e.kind === "executed"), "await ask prevents guarded body from running");
check((await api("GET", "/session/status"))[launch.sessionID]?.type === "busy", "unanswered ask blocks turn");
await reply(first.id, "once");
await completed("permission"); await idle();
check(log().some(e => e.kind === "answer" && e.value.type === "undefined"), "once resolves ask with undefined");

await prompt("permission");
const rejected = await pending(); await reply(rejected.id, "reject"); await idle();
check(log().some(e => e.kind === "rejected" && e.value.name === "PermissionRejectedError"), "reject throws PermissionRejectedError");
await prompt("permission");
const corrected = await pending();
await api("POST", `/permission/${corrected.id}/reply`, { reply: "reject", message: "PROBE_REJECTION_FEEDBACK" });
await idle();
check(log().some(e => e.kind === "rejected" && e.value.message.includes("PROBE_REJECTION_FEEDBACK")),
  "API rejection feedback is an exception, not a successful answer string");

await prompt("generic"); const aborted = await pending();
await api("POST", `/session/${launch.sessionID}/abort`); await idle();
check((await api("GET", "/permission")).some(p => p.id === aborted.id), "abort leaves permission request pending");
const executedBefore = log().filter(e => e.kind === "executed").length;
await reply(aborted.id, "once");
await until("late resumed body", () => log().filter(e => e.kind === "executed").length > executedBefore);
check(log().filter(e => e.kind === "executed").length === executedBefore + 1, "late approval resumes plugin body after abort");

await prompt("permission"); const deleted = await pending();
await api("DELETE", `/session/${launch.sessionID}`);
check((await api("GET", "/permission")).some(p => p.id === deleted.id), "session deletion leaves permission request pending");
const beforeDeleteReply = log().filter(e => e.kind === "executed").length;
await reply(deleted.id, "once");
await until("late deleted body", () => log().filter(e => e.kind === "executed").length > beforeDeleteReply);
check(true, "late approval resumes plugin body after session deletion");
const fresh = await api("POST", "/session", { title: "headless-after-delete" });
launch.sessionID = fresh.id;
fs.writeFileSync(path.join(root, "launch.json"), JSON.stringify(launch, null, 2));

for (const mode of ["block", "force", "toast", "draft", "dialog-prompt", "question"]) {
  const count = (await api("GET", `/session/${launch.sessionID}/message`)).length;
  await prompt(mode);
  await until("new tool " + mode, async () => (await api("GET", `/session/${launch.sessionID}/message`)).length > count + 1);
  const questions = mode === "question" ? await until("question or completed turn", async () => {
    const items = await api("GET", "/question");
    if (items.length) return items;
    return (await api("GET", "/session/status"))[launch.sessionID] ? false : [];
  }) : await api("GET", "/question");
  if (questions.length) {
    check(mode === "question", "only builtin question creates question request");
    await api("POST", `/question/${questions[0].id}/reject`);
  }
  await idle();
}
const messages = await api("GET", `/session/${launch.sessionID}/message`);
fs.writeFileSync(path.join(root, "history.json"), JSON.stringify(messages, null, 2));
const parts = messages.flatMap(m => m.parts);
check(parts.some(p => p.type === "tool" && p.tool === "bash" && p.state.error?.includes("PROBE_PLUGIN_DENY_REASON")), "denial reason in saved tool error");
check(parts.some(p => p.type === "tool" && p.tool === "bash" && p.state.status === "completed" && p.state.input.command === "printf PROBE_FORCE"),
  "permission.ask hook did not force allowed bash to ask");
check(!log().some(e => e.kind === "permission.hook"), "legacy permission.ask callback never invoked in measured paths");
check(!fs.existsSync(path.join(root, "tui.jsonl")), "serve-only did not load TUI dialog plugin");

await prompt("config-force"); const forced = await pending();
check(forced.permission === "bash" && forced.patterns.includes("printf PROBE_CONFIG_FORCE"), "plugin config hook forces exact bash pattern into native ask");
await reply(forced.id, "reject"); await idle();
const wire = fs.readFileSync(path.join(root, "requests.jsonl"), "utf8");
check(wire.includes("PROBE_PLUGIN_DENY_REASON"), "denial reason reaches next provider request");
check(wire.includes("PROBE_HISTORY_CONTROL:toast"), "ordinary tool-result positive control reaches provider");
check(!wire.includes("PROBE_EPHEMERAL_TOAST"), "toast absent from provider requests with positive control present");
const creation = await fetch(launch.base + "/question", { method: "POST",
  headers: { "content-type": "application/json" }, body: JSON.stringify({ sessionID: launch.sessionID, questions: [] }) });
const creationText = await creation.text();
fs.writeFileSync(path.join(root, "question-create-response.txt"), `${creation.status}\n${creationText}`);
check(creation.status === 200 && creationText.startsWith("<!doctype html>") && !(await api("GET", "/question")).length,
  "POST /question falls back to HTML instead of creating a question");
launch.sessionID = (await api("POST", "/session", { title: "native-question-lifecycle" })).id;
fs.writeFileSync(path.join(root, "launch.json"), JSON.stringify(launch, null, 2));
await prompt("question");
const question = await until("question for abort", async () => (await api("GET", "/question"))[0]);
await api("POST", `/session/${launch.sessionID}/abort`); await idle();
check((await api("GET", "/question")).some(q => q.id === question.id), "native question remains pending after abort");
await api("DELETE", `/session/${launch.sessionID}`);
check((await api("GET", "/question")).some(q => q.id === question.id), "native question remains pending after session deletion");
await api("POST", `/question/${question.id}/reject`);
check(!(await api("GET", "/question")).length, "explicit reject clears stale native question");
console.log(JSON.stringify({ node: process.version, checks, result: "passed" }));
