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
if (process.platform === "linux" && process.env.KIT_RESOURCE_WATCHDOG_PID !== String(process.ppid)) {
  const repository = path.resolve(here, "../..");
  const log = path.join(repository, ".cortexkit/internal-docs/investigations", `linux-resource-question-surface-${Date.now()}.log`);
  const result = spawnSync("python3", [path.join(repository, "probes/linux_resource_watchdog.py"),
    "--log", log, "--case", "opencode1-question-surface", "--",
    process.execPath, fileURLToPath(import.meta.url), ...process.argv.slice(2)], { stdio: "inherit" });
  if (result.error) throw result.error;
  process.exit(result.status ?? 1);
}
const [command = "help", label = "case", ...args] = process.argv.slice(2);
if (!/^[a-z0-9-]+$/.test(label)) throw new Error("Use an alphanumeric case label");
const root = path.join(runtime, label);
const ledgerPath = path.join(runtime, "question-surface-host-ledger.json");
const json = (file, value) => fs.writeFileSync(file, JSON.stringify(value, null, 2));
const load = file => JSON.parse(fs.readFileSync(file, "utf8"));
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
const listener = () => spawnSync("lsof", ["-nP", "-iTCP:9999", "-sTCP:LISTEN"], { encoding: "utf8" }).stdout;
const append = (file, data) => fs.appendFileSync(path.join(root, file), JSON.stringify(data) + "\n");
function readLedger() {
  try { const entries = JSON.parse(fs.readFileSync(ledgerPath, "utf8")); return Array.isArray(entries) ? entries : []; }
  catch (error) { if (error.code === "ENOENT") return []; throw error; }
}
function writeLedger(entries) {
  const temporary = `${ledgerPath}.tmp-${process.pid}`;
  fs.writeFileSync(temporary, JSON.stringify(entries), { mode: 0o600 });
  fs.renameSync(temporary, ledgerPath);
  fs.chmodSync(ledgerPath, 0o600);
}
// One `ps` call gives the start time, the group and the command line of the same sample.
// Three separate calls would describe three different moments and could mix up a process
// that exited in between with whatever took its number.
function identity(pid) {
  const wanted = Number(pid);
  if (!Number.isInteger(wanted) || wanted <= 1) return null;
  const row = spawnSync("ps", ["-p", String(wanted), "-o", "lstart=,pgid=,command="], { encoding: "utf8" });
  if (row.status !== 0) return null;
  const line = row.stdout.replace(/\s+$/, "");
  if (!line.trim()) return null;
  // lstart is fixed-width ("Wed Oct 23 10:15:04 2026"); the group and the command follow it.
  const fields = /^(\w{3} \w{3} +\d+ \d\d:\d\d:\d\d \d{4})\s+(\d+)\s+(.*)$/.exec(line);
  if (!fields) return null;
  const pgid = Number(fields[2]);
  if (!Number.isInteger(pgid) || pgid <= 1) return null;
  return { start_time: fields[1].replace(/\s+/g, " "), command: fields[3], argv: splitCommand(fields[3]), pgid };
}
function splitCommand(commandLine) {
  return commandLine.trim().split(/\s+/);
}
// Where the process's code lives, not merely what its arguments mention. Only the
// executable's own name and the directory it sits in count.
function commandPointsInto(argv, runtimeDir) {
  if (!argv || !argv.length) return false;
  const resolved = path.resolve(runtimeDir);
  const lexical = path.resolve(argv[0]);
  const aliases = [lexical];
  try { aliases.push(fs.realpathSync(lexical)); } catch {}
  return aliases.some(alias => alias === resolved || alias.startsWith(resolved + path.sep));
}
function recordMatches(record) {
  const runtimeDir = path.resolve(record.runtime_dir ?? "");
  const relative = path.relative(runtime, runtimeDir);
  if (!record.pid || !record.start_time || !relative || relative === ".."
      || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) return false;
  // Group leadership is required: a host this probe started leads its own new session, so
  // its group is its pid. A record naming any other group is refused.
  if (Number(record.pgid) !== Number(record.pid)) return false;
  // The live start time and the private executable must still match; the group is only
  // reported, because a member of the group is not proof about its other members.
  const current = identity(record.pid);
  return Boolean(current && current.start_time === record.start_time
    && commandPointsInto(current.argv, runtimeDir));
}
function processExists(pid) {
  try { process.kill(pid, 0); return true; }
  catch (error) { if (error.code === "ESRCH") return false; if (error.code === "EPERM") return true; throw error; }
}
async function waitForProcessExit(pid, milliseconds) {
  const deadline = Date.now() + milliseconds;
  while (Date.now() < deadline) {
    if (!processExists(pid)) return true;
    await delay(50);
  }
  return !processExists(pid);
}
// One process, signalled by its own pid, after the creation identity recorded when it
// started has been re-read. Nothing here signals a process group: its other members were
// started by the host, and none of them was recorded at launch. A child this driver still
// holds is signalled through its handle, which reserves the pid until its exit is read.
async function terminateProcess(record, child = null) {
  const pid = Number(record.pid);
  if (!Number.isInteger(pid) || pid <= 1) throw new Error("Refusing to signal a special process id");
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
  } else {
    if (!recordMatches(record)) throw new Error("Refusing to signal an unverified private host process");
    try { process.kill(pid, "SIGTERM"); } catch (error) { if (error.code !== "ESRCH") throw error; }
  }
  if (await waitForProcessExit(pid, 5000)) return;
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGKILL");
  } else {
    // Escalation re-reads the identity first: a number that now belongs to something else
    // is refused rather than killed.
    if (!recordMatches(record)) throw new Error("Private host identity changed; refusing to escalate");
    try { process.kill(pid, "SIGKILL"); } catch (error) { if (error.code !== "ESRCH") throw error; }
  }
  if (!await waitForProcessExit(pid, 5000)) throw new Error(`Private host process ${pid} survived SIGKILL`);
}
async function reapPreviousRun() {
  fs.mkdirSync(runtime, { recursive: true, mode: 0o700 });
  fs.chmodSync(runtime, 0o700);
  for (const record of readLedger()) if (recordMatches(record)) await terminateProcess(record);
  writeLedger([]);
}
async function reapOrphanedRun() {
  fs.mkdirSync(runtime, { recursive: true, mode: 0o700 });
  fs.chmodSync(runtime, 0o700);
  const active = [];
  for (const record of readLedger()) {
    const driver = identity(record.driver_pid);
    // Action and attach commands reuse a host while its original start driver is alive.
    if (driver && driver.start_time === record.driver_start_time) {
      active.push(record);
    } else if (recordMatches(record)) {
      await terminateProcess(record);
    }
  }
  writeLedger(active);
}
function removeRecord(pid) {
  writeLedger(readLedger().filter(record => record.pid !== pid));
}
async function request(launch, method, route, body) {
  if (new URL(launch.base).port === "9999") throw new Error("Refusing to contact operator port 9999");
  const response = await fetch(launch.base + route, { method,
    headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await response.text();
  let data; try { data = JSON.parse(text); } catch { data = text; }
  return { status: response.status, data };
}

if (command === "start") await reapPreviousRun();
else await reapOrphanedRun();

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
  if (port === 9999) throw new Error("Refusing to start on operator port 9999");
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
  const argv = ["serve", "--hostname", "127.0.0.1", "--port", String(port), "--dir", path.join(root, "project"), "--print-logs"];
  const launch = { binary, argv, env, cwd: path.join(root, "project"), base: `http://127.0.0.1:${port}`, version };
  const log = fs.openSync(path.join(root, "server.log"), "a");
  const driverIdentity = identity(process.pid);
  if (!driverIdentity) throw new Error("Could not verify the question-surface driver identity");
  const child = spawn(binary, argv, { env, cwd: launch.cwd, stdio: ["ignore", log, log], detached: true });
  const identityAtStart = identity(child.pid);
  if (!identityAtStart || identityAtStart.pgid !== child.pid || !commandPointsInto(identityAtStart.argv, root)) {
    // The launch failed, but the child is still ours and unreaped: stop it by its own pid.
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    throw new Error("Could not verify the private OpenCode process identity");
  }
  const record = { pid: child.pid, pgid: identityAtStart.pgid, start_time: identityAtStart.start_time, runtime_dir: root,
    executable: identityAtStart.argv[0], driver_pid: process.pid, driver_start_time: driverIdentity.start_time };
  writeLedger([...readLedger(), record]);
  launch.pid = child.pid;
  json(path.join(root, "launch.json"), launch);
  const stopOnSignal = signum => {
    void terminateProcess(record).catch(error => console.error("Private host cleanup failed:", error))
      .finally(() => process.exit(128 + signum));
  };
  const onTerm = () => stopOnSignal(15), onInterrupt = () => stopOnSignal(2);
  process.once("SIGTERM", onTerm); process.once("SIGINT", onInterrupt);
  child.on("exit", (code, signal) => {
    json(path.join(root, "exit.json"), { code, signal });
    json(path.join(root, "operator-after.json"), listener());
    removeRecord(child.pid);
    fs.closeSync(log);
    provider.close();
  });
  try {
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
  } catch (error) {
    process.off("SIGTERM", onTerm); process.off("SIGINT", onInterrupt);
    try {
      if (recordMatches(record)) await terminateProcess(record);
      else if (child.exitCode === null && child.signalCode === null) throw new Error("Private host identity changed during startup");
    } finally { removeRecord(child.pid); }
    throw error;
  }
} else if (command === "attach") {
  const launch = load(path.join(root, "launch.json"));
  if (new URL(launch.base).port === "9999") throw new Error("Refusing to attach to operator port 9999");
  const child = spawn(launch.binary, ["attach", launch.base, "--dir", launch.cwd, "--session", launch.sessionID],
    { env: launch.env, cwd: launch.cwd, stdio: "inherit", detached: true });
  // The attach process is this driver's own child; it is stopped through its handle, which
  // reserves the pid until its exit is read. Its group is not signalled.
  const stopAttach = signum => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
    void waitForProcessExit(child.pid, 5000).then(async stopped => {
      if (!stopped && child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
        await waitForProcessExit(child.pid, 5000);
      }
    }).finally(() => process.exit(128 + signum));
  };
  process.once("SIGTERM", () => stopAttach(15));
  process.once("SIGINT", () => stopAttach(2));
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
  } else if (action === "stop") {
    const record = readLedger().find(entry => entry.pid === launch.pid);
    if (!record) throw new Error("No recorded private host matches this launch");
    await terminateProcess(record);
    removeRecord(record.pid);
    result = { stopped: record.pid };
  }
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
