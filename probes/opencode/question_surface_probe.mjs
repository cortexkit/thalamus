#!/usr/bin/env node
// Launches private OpenCode 1.18.35 and a fake local provider, or controls that
// private fixture. No real credentials, user config, daemon, or port 9999 are used.
import fs from "node:fs";
import path from "node:path";
import http from "node:http";
import net from "node:net";
import { fileURLToPath } from "node:url";
import { spawn, spawnSync } from "node:child_process";

const here = path.dirname(fileURLToPath(import.meta.url));
const runtime = path.join(here, ".question-surface-runtime");
const [command = "help", label = "case", ...args] = process.argv.slice(2);
if (!/^[a-z0-9-]+$/.test(label)) throw new Error("Use an alphanumeric case label");
const root = path.join(runtime, label);
const json = (file, value) => fs.writeFileSync(file, JSON.stringify(value, null, 2));
const load = file => JSON.parse(fs.readFileSync(file, "utf8"));
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
const listener = () => spawnSync("lsof", ["-nP", "-iTCP:9999", "-sTCP:LISTEN"], { encoding: "utf8" }).stdout;
const append = (file, data) => fs.appendFileSync(path.join(root, file), JSON.stringify(data) + "\n");
async function request(launch, method, route, body) {
  const response = await fetch(launch.base + route, { method,
    headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await response.text();
  let data; try { data = JSON.parse(text); } catch { data = text; }
  return { status: response.status, data };
}

if (command === "start") {
  fs.mkdirSync(root, { recursive: false, mode: 0o700 });
  const binary = path.resolve(process.env.THALAMUS_OPENCODE_BIN ?? path.join(runtime,
    "install/node_modules/opencode-darwin-arm64/bin/opencode"));
  for (const dir of ["home", "config", "data", "state", "cache", "tmp", "project"]) fs.mkdirSync(path.join(root, dir));
  const env = { PATH: process.env.PATH, HOME: path.join(root, "home"),
    XDG_CONFIG_HOME: path.join(root, "config"), XDG_DATA_HOME: path.join(root, "data"),
    XDG_STATE_HOME: path.join(root, "state"), XDG_CACHE_HOME: path.join(root, "cache"),
    TMPDIR: path.join(root, "tmp"), TERM: "xterm-256color", LANG: "en_US.UTF-8",
    OPENCODE_DISABLE_AUTOUPDATE: "true", OPENCODE_DISABLE_DEFAULT_PLUGINS: "true",
    OPENCODE_DISABLE_MODELS_FETCH: "true", OPENCODE_DISABLE_LSP_DOWNLOAD: "true",
    OPENCODE_CONFIG: path.join(root, "opencode.json"),
    PROBE_PLUGIN_LOG: path.join(root, "plugin.jsonl"),
    PROBE_TUI_LOG: path.join(root, "tui.jsonl"),
    PROBE_PLUGIN_MODULE: path.join(runtime, "install/node_modules/@opencode-ai/plugin/dist/index.js") };
  const version = spawnSync(binary, ["--version"], { env, encoding: "utf8" }).stdout.trim();
  if (version !== "1.18.35") throw new Error("Expected 1.18.35, got " + version);
  json(path.join(root, "operator-before.json"), listener());
  const provider = http.createServer(async (req, res) => {
    let raw = ""; for await (const chunk of req) raw += chunk;
    if (req.method !== "POST") { res.writeHead(200); res.end("{}"); return; }
    const body = JSON.parse(raw);
    append("requests.jsonl", { path: req.url, body });
    const messages = body.messages ?? [];
    const lastUser = messages.findLastIndex(m => m.role === "user");
    const turn = messages.slice(lastUser);
    const mode = JSON.stringify(messages[lastUser] ?? {}).match(/PROBE=([a-z-]+)/)?.[1];
    const toolDone = turn.some(m => m.role === "tool");
    let delta = { role: "assistant", content: "PROBE_AFTER_TOOL" };
    let finish = "stop";
    if (mode && !toolDone) {
      let name = "surface", values = { mode };
      if (["block", "native", "force", "config-force"].includes(mode)) {
        name = "bash"; values = { command: "printf PROBE_" + mode.toUpperCase().replaceAll("-", "_"), description: "Offline fixture marker" };
      }
      if (mode === "question") {
        name = "question"; values = { questions: [{ header: "Fixture", question: "May the offline fixture proceed?",
          options: [{ label: "Approve", description: "Record approval" }, { label: "Deny", description: "Record denial" }] }] };
      }
      delta = { role: "assistant", tool_calls: [{ index: 0, id: "call_" + Date.now(), type: "function",
        function: { name, arguments: JSON.stringify(values) } }] };
      finish = "tool_calls";
    }
    res.writeHead(200, { "content-type": "text/event-stream" });
    const chunk = { id: "chatcmpl-probe", object: "chat.completion.chunk", created: 1, model: "probe" };
    res.end("data: " + JSON.stringify({ ...chunk, choices: [{ index: 0, delta, finish_reason: null }] }) + "\n\n" +
      "data: " + JSON.stringify({ ...chunk, choices: [{ index: 0, delta: {}, finish_reason: finish }],
        usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 } }) + "\n\ndata: [DONE]\n\n");
  });
  await new Promise(resolve => provider.listen(0, "127.0.0.1", resolve));
  const reservation = net.createServer();
  await new Promise(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const port = reservation.address().port;
  await new Promise(resolve => reservation.close(resolve));
  if (port === 9999) throw new Error("Reserved operator port");
  fs.copyFileSync(path.join(here, "question_surface_plugin.mjs"), path.join(root, "plugin.mjs"));
  fs.copyFileSync(path.join(here, "question_surface_tui.mjs"), path.join(root, "tui.mjs"));
  fs.mkdirSync(path.join(root, "config/opencode"), { recursive: true });
  json(path.join(root, "config/opencode/tui.json"), { plugin: ["file://" + path.join(root, "tui.mjs")] });
  const permission = { "*": "allow", edit: "ask", probe_question: "ask", bash: { "*": "allow", "printf PROBE_NATIVE": "ask" } };
  if (args.includes("--allow-edit")) permission.edit = "allow";
  json(env.OPENCODE_CONFIG, { model: "probe/probe", small_model: "probe/probe", enabled_providers: ["probe"],
    share: "disabled", autoupdate: false, plugin: ["file://" + path.join(root, "plugin.mjs")], permission,
    provider: { probe: { npm: "@ai-sdk/openai-compatible", name: "Offline fixture",
      options: { baseURL: `http://127.0.0.1:${provider.address().port}/v1`, apiKey: "question-surface-dummy" },
      models: { probe: { name: "Probe", limit: { context: 32768, output: 1024 } } } } } });
  const argv = ["serve", "--hostname", "127.0.0.1", "--port", String(port), "--print-logs"];
  const launch = { binary, argv, env, cwd: path.join(root, "project"), base: `http://127.0.0.1:${port}`, version };
  const log = fs.openSync(path.join(root, "server.log"), "a");
  const child = spawn(binary, argv, { env, cwd: launch.cwd, stdio: ["ignore", log, log] });
  launch.pid = child.pid;
  json(path.join(root, "launch.json"), launch);
  const stop = () => child.kill("SIGTERM");
  process.on("SIGTERM", stop); process.on("SIGINT", stop);
  child.on("exit", (code, signal) => {
    json(path.join(root, "exit.json"), { code, signal });
    json(path.join(root, "operator-after.json"), listener());
    provider.close();
  });
  for (let attempt = 0; attempt < 200; attempt++) {
    try { if ((await request(launch, "GET", "/global/health")).status === 200) break; } catch {}
    if (attempt === 199) throw new Error("Private server did not start");
    await delay(100);
  }
  const session = await request(launch, "POST", "/session", { title: label });
  if (session.status !== 200 || !session.data.id) throw new Error(JSON.stringify(session));
  launch.sessionID = session.data.id;
  json(path.join(root, "launch.json"), launch);
  const events = await fetch(launch.base + "/event");
  (async () => { try { for await (const chunk of events.body) fs.appendFileSync(path.join(root, "events.sse"), chunk); } catch {} })();
  console.log(JSON.stringify({ root, ...launch }));
} else if (command === "attach") {
  const launch = load(path.join(root, "launch.json"));
  const child = spawn(launch.binary, ["attach", launch.base, "--dir", launch.cwd, "--session", launch.sessionID],
    { env: launch.env, cwd: launch.cwd, stdio: "inherit" });
  child.on("exit", code => process.exit(code ?? 1));
} else if (command === "action") {
  const launch = load(path.join(root, "launch.json"));
  const [action, value] = args;
  let result;
  if (action === "new") {
    result = await request(launch, "POST", "/session", { title: value ?? label });
    if (!result.data.id) throw new Error(JSON.stringify(result));
    launch.sessionID = result.data.id;
    json(path.join(root, "launch.json"), launch);
  } else if (action === "prompt") result = await request(launch, "POST", `/session/${launch.sessionID}/prompt_async`,
    { parts: [{ type: "text", text: "PROBE=" + value }], model: { providerID: "probe", modelID: "probe" } });
  else if (action === "abort") result = await request(launch, "POST", `/session/${launch.sessionID}/abort`);
  else if (action === "delete") result = await request(launch, "DELETE", `/session/${launch.sessionID}`);
  else if (action === "get") result = await request(launch, "GET", value);
  else if (action === "select") result = await request(launch, "POST", "/tui/select-session", { sessionID: launch.sessionID });
  else if (action === "reply") {
    const pending = await request(launch, "GET", "/permission");
    result = await request(launch, "POST", `/permission/${pending.data[0].id}/reply`, { reply: value });
  } else if (action === "stop") { process.kill(launch.pid, "SIGTERM"); result = { stopped: launch.pid }; }
  else if (action === "snapshot") {
    result = {};
    for (const route of ["/permission", "/question", "/session/status", `/session/${launch.sessionID}/message`]) {
      result[route] = await request(launch, "GET", route);
    }
    json(path.join(root, `snapshot-${value ?? Date.now()}.json`), result);
  } else throw new Error("Unknown action");
  append("actions.jsonl", { time: Date.now(), action, value, result });
  console.log(JSON.stringify(result, null, 2));
} else {
  console.log("start CASE [--allow-edit] | attach CASE | action CASE prompt MODE|snapshot LABEL|abort|delete|reply once|stop|get ROUTE");
}
