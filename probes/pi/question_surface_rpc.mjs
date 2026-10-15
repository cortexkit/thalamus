#!/usr/bin/env node
/**
 * Exercise Pi's extension-UI wire protocol with a synthetic host, not a human TUI.
 * Matching-ID answers and cancellations are explicit. An abort is sent with a dialog
 * open; a delayed reply tests whether an unsignalled question remains pending.
 * Usage: THALAMUS_PI_BIN=/absolute/release/pi node <this> FRESH-CASE
 */
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";

const here = path.dirname(fileURLToPath(import.meta.url));
const label = process.argv[2];
if (!label || !/^[a-z0-9-]+$/.test(label)) throw new Error("Supply a fresh case name");
const root = path.join(here, ".question-surface-runtime", label);
const child = spawn(process.execPath, [path.join(here, "question_surface_probe.mjs"), label, "--rpc"], {
  env: process.env, stdio: ["pipe", "pipe", "inherit"],
});
const lines = readline.createInterface({ input: child.stdout });
const events = [];
const pending = new Set();
lines.on("line", line => {
  const event = JSON.parse(line);
  events.push(event);
  for (const resolve of pending) resolve();
});
const send = data => child.stdin.write(JSON.stringify(data) + "\n");
const wait = (predicate, from) => new Promise((resolve, reject) => {
  const check = () => {
    const found = events.slice(from).find(predicate);
    if (found) { clearTimeout(timer); pending.delete(check); resolve(found); }
  };
  const timer = setTimeout(() => { pending.delete(check); reject(new Error("RPC event timeout")); }, 15000);
  pending.add(check);
  check();
});
/** @type {Array<[string, {confirmed?: boolean, cancelled?: boolean, value?: string}?, string?]>} */
const specs = [
  ["confirm", { confirmed: true }], ["confirm", { confirmed: false }], ["confirm", { cancelled: true }],
  ["select", { value: "Allow once" }], ["select", { value: "Deny once" }], ["select", { cancelled: true }],
  ["input", { value: "allow" }], ["input", { value: "reviewed fixture" }], ["input", { value: "" }],
  ["input", { cancelled: true }], ["notice"], ["deny"], ["abort"],
  ["confirm", { confirmed: true }, "abort"], ["confirm-signal", { confirmed: true }, "abort"],
  ["select-signal", { value: "Allow once" }, "abort"], ["input-signal", { value: "allow" }, "abort"],
  ["abort-context"],
];
let checks = 0;
try {
  for (const [action, response, abort] of specs) {
    const from = events.length;
    send({ id: `prompt-${from}`, type: "prompt", message: `PROBE ${action}` });
    if (response) {
      const request = await wait(e => e.type === "extension_ui_request", from);
      assert.equal(request.method, action.split("-")[0]); checks++;
      if (abort) {
        send({ id: `abort-${from}`, type: "abort" });
        if (!action.includes("signal")) {
          // Observe a bounded wait without treating it as a Pi timeout. No answer
          // should have resolved before the host supplies its delayed response.
          await new Promise(resolve => setTimeout(resolve, 300));
          assert.equal(events.slice(from).some(e => e.type === "agent_end"), false); checks++;
          const log = fs.readFileSync(path.join(root, "extension.jsonl"), "utf8");
          assert.equal(JSON.parse(log.trim().split("\n").at(-1)).kind, "question_open"); checks++;
        } else {
          await wait(e => e.type === "agent_end", from);
        }
      }
      send({ type: "extension_ui_response", id: request.id, ...response });
    }
    await wait(e => e.type === "agent_end", from);
    if (response) {
      const entries = fs.readFileSync(path.join(root, "extension.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
      const answer = entries.filter(e => e.kind === "question_answer").at(-1);
      const cancelled = response.cancelled || (abort && action.includes("signal"));
      const expected = action.startsWith("confirm") ? (cancelled ? false : response.confirmed) :
        (cancelled ? undefined : response.value);
      assert.equal(answer.defined, expected !== undefined); checks++;
      assert.equal(answer.answer, expected); checks++;
    }
    console.log(`completed RPC case: ${action}${abort ? " + abort" : ""}`);
  }
  // A normal subsequent prompt tests that late signal-cancelled answers did not
  // resurrect their calls and provides another request for the history controls.
  const from = events.length;
  send({ type: "prompt", message: "history followup" });
  await wait(e => e.type === "agent_end", from);
  console.log(`Node ${process.version}: ${checks} protocol assertions, ${specs.length + 1} turns completed`);
} finally {
  child.stdin.end();
}
const exit = await new Promise(resolve => child.on("exit", code => resolve(code)));
assert.equal(exit, 0);
