#!/usr/bin/env node
/**
 * Run the pinned Pi release, never the user's launcher, against a loopback-only fake
 * model with an empty private HOME/agent directory. TUI mode inherits the caller's
 * PTY (capture its rendered screen); RPC mode logs and forwards JSON lines verbatim.
 * Usage: THALAMUS_PI_BIN=/absolute/release/node_modules/.bin/pi node <this> CASE [--rpc]
 * Evidence stays under .question-surface-runtime/CASE; existing cases are refused.
 */
import fs from "node:fs";
import path from "node:path";
import http from "node:http";
import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

process.umask(0o077);
const here = path.dirname(fileURLToPath(import.meta.url));
const [label, ...flags] = process.argv.slice(2);
if (!label || !/^[a-z0-9-]+$/.test(label) || flags.some(f => f !== "--rpc")) {
  throw new Error("Usage: question_surface_probe.mjs CASE [--rpc]");
}
const binary = process.env.THALAMUS_PI_BIN;
if (!binary || !path.isAbsolute(binary)) throw new Error("Set THALAMUS_PI_BIN to the release executable");
const root = path.join(here, ".question-surface-runtime", label);
fs.mkdirSync(root, { mode: 0o700 });
for (const dir of ["home", "agent", "sessions", "work", "tmp"]) fs.mkdirSync(path.join(root, dir));
const save = (name, obj) => fs.writeFileSync(path.join(root, name), JSON.stringify(obj, null, 2) + "\n");
const append = (name, obj) => fs.appendFileSync(path.join(root, name), JSON.stringify(obj) + "\n");
const env = {
  PATH: `${path.dirname(process.execPath)}:/usr/bin:/bin`, HOME: path.join(root, "home"),
  TMPDIR: path.join(root, "tmp"), LANG: "en_US.UTF-8", TERM: "xterm-256color",
  PI_CODING_AGENT_DIR: path.join(root, "agent"), PI_OFFLINE: "1", PI_SKIP_VERSION_CHECK: "1",
  PI_TELEMETRY: "0", PROBE_EXT_LOG: path.join(root, "extension.jsonl"),
};
const version = spawnSync(binary, ["--version"], { env, cwd: path.join(root, "work"), encoding: "utf8" });
save("version.json", { status: version.status, stdout: version.stdout, stderr: version.stderr });
if (version.status !== 0 || version.stdout.trim() !== "1.1.0") throw new Error("Expected Pi 1.1.0");
let requestNo = 0;
const server = http.createServer(async (req, res) => {
  let raw = "";
  for await (const chunk of req) raw += chunk;
  let body;
  try { body = JSON.parse(raw); } catch { res.writeHead(400).end(); return; }
  append("requests.jsonl", { at: new Date().toISOString(), path: req.url, body });
  const messages = body.messages ?? [];
  const latest = messages.filter(m => m.role === "user").at(-1)?.content ?? "";
  const text = typeof latest === "string" ? latest : JSON.stringify(latest);
  const action = text.match(/PROBE ([a-z-]+)/)?.[1];
  const toolTurn = action && messages.at(-1)?.role === "user";
  let delta = { role: "assistant", content: "PROBE_DONE" };
  if (toolTurn) {
    delta = { role: "assistant", content: null, tool_calls: [action, "control"].map((a, index) => ({
      index, id: `fixture_${++requestNo}`, type: "function",
      function: { name: "probe_echo", arguments: JSON.stringify({ action: a }) },
    })) };
  }
  res.writeHead(200, { "Content-Type": "text/event-stream" });
  const chunk = (d, finish) => ({ id: "chatcmpl-fixture", object: "chat.completion.chunk", created: 1,
    model: "probe", choices: [{ index: 0, delta: d, finish_reason: finish }] });
  res.end(`data: ${JSON.stringify(chunk(delta, null))}\n\ndata: ${JSON.stringify({
    ...chunk({}, toolTurn ? "tool_calls" : "stop"),
    usage: { prompt_tokens: 11, completion_tokens: 2, total_tokens: 13 },
  })}\n\ndata: [DONE]\n\n`);
});
await new Promise(resolve => server.listen(0, "127.0.0.1", () => resolve(undefined)));
const address = server.address();
if (!address || typeof address === "string") throw new Error("Expected a loopback TCP listener");
save("agent/models.json", { providers: { probe: {
  baseUrl: `http://127.0.0.1:${address.port}/v1`, api: "openai-completions",
  apiKey: "question-surface-dummy", models: [{ id: "probe", name: "Probe", contextWindow: 32768,
    maxTokens: 1024, input: ["text"], reasoning: false }],
} } });
save("agent/settings.json", { defaultProvider: "probe", defaultModel: "probe",
  compaction: { enabled: false }, retry: { enabled: false }, showChangelog: false });
const extension = path.join(root, "extension.mjs");
fs.copyFileSync(path.join(here, "question_surface_extension.mjs"), extension);
const rpc = flags.includes("--rpc");
const args = [
  ...(rpc ? ["--mode", "rpc"] : []), "--session-dir", path.join(root, "sessions"),
  "--no-extensions", "--extension", extension, "--no-skills", "--no-prompt-templates",
  "--no-context-files", "--no-mcp", "--no-approve", "--offline", "--provider", "probe", "--model", "probe",
];
save("launch.json", { executable: binary, args, cwd: path.join(root, "work"), env,
  node: process.version, tty: { columns: process.stdout.columns, rows: process.stdout.rows } });
console.error(`PRIVATE_CASE=${root}\nPI_VERSION=${version.stdout.trim()}`);
const child = spawn(binary, args, { env, cwd: path.join(root, "work"), stdio: rpc ? ["pipe", "pipe", "pipe"] : "inherit" });
let cap;
if (rpc) {
  cap = fs.createWriteStream(path.join(root, "rpc-stdout.jsonl"));
  child.stdout.pipe(cap);
  child.stdout.pipe(process.stdout);
  child.stderr.pipe(fs.createWriteStream(path.join(root, "rpc-stderr.log")));
  process.stdin.on("data", data => { fs.appendFileSync(path.join(root, "rpc-stdin.jsonl"), data); child.stdin.write(data); });
  process.stdin.on("end", () => child.stdin.end());
}
const timeout = setTimeout(() => { append("runner.jsonl", { kind: "external_timeout" }); child.kill("SIGTERM"); }, 20 * 60 * 1000);
const result = await new Promise(resolve => child.on("exit", (code, signal) => resolve({ code, signal })));
clearTimeout(timeout);
save("exit.json", result);
server.closeAllConnections();
server.close();
process.stdin.pause();
process.exitCode = result.code ?? 1;
