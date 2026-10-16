import { createServer } from "node:http";
import { randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { mkdir, lstat, readdir, readFile, writeFile, unlink, rename } from "node:fs/promises";
import { join } from "node:path";
import { homedir } from "node:os";
import { boundedJSON, MAX_BYTES, uiError, readLines } from "./transport.mjs";

export function uiStateRoot(env = process.env) {
  return join(env.XDG_STATE_HOME ?? join(env.HOME ?? homedir(), ".local", "state"), "thalamus", "mc-ui");
}
export async function privateDirectory(path) {
  await mkdir(path, { recursive: true, mode: 0o700 });
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.isSymbolicLink() || (stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid())) {
    throw uiError("not_admitted", "UI state directory must be owner-only");
  }
}
async function privateFile(path) {
  const stat = await lstat(path);
  if (!stat.isFile() || stat.isSymbolicLink() || (stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid())) throw uiError("not_admitted", "UI discovery file must be owner-only");
  return JSON.parse(await readFile(path, "utf8"));
}
const wireError = (error) => ({ source: error.source ?? "relay", code: error.code ?? "ui_notice_unsupported", retryable: error.retryable ?? false, message: error.message,
  ...Object.fromEntries(["request_id", "command_id", "job_id"].filter((key) => error[key] !== undefined).map((key) => [key, error[key]])) });
async function body(req) {
  let size = 0;
  const chunks = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BYTES) throw uiError("invalid_arguments", "IPC request too large");
    chunks.push(chunk);
  }
  try { return JSON.parse(Buffer.concat(chunks).toString("utf8")); }
  catch { throw uiError("invalid_arguments", "IPC JSON required"); }
}
export async function startUiIpc({ root = uiStateRoot(), dispatch, text = (notice) => new Promise((resolve, reject) => {
  process.stderr.write(`${notice.title}: ${notice.text}\n`, (error) => error ? reject(error) : resolve("shown"));
}) }) {
  await privateDirectory(root);
  const token = randomBytes(32).toString("hex");
  const launch = randomUUID();
  const file = join(root, `${launch}.json`);
  const clients = new Map();
  const pending = new Map();
  const json = (res, status, value) => { res.writeHead(status, { "Content-Type": "application/json" }); res.end(JSON.stringify(value)); };
  const server = createServer(async (req, res) => {
    req.socket.unref();
    const provided = Buffer.from(req.headers.authorization ?? "");
    const expected = Buffer.from(`Bearer ${token}`);
    if (provided.length !== expected.length || !timingSafeEqual(provided, expected) || req.url.includes("?")) return json(res, 401, { error: wireError(uiError("not_admitted", "IPC authentication required")) });
    try {
      if (req.method === "GET" && req.url === "/actions") {
        const session = req.headers["x-thalamus-session"];
        if (typeof session !== "string" || !(await dispatch("session-owner", { sessionId: session })).owned) throw uiError("not_admitted", "IPC session not owned");
        clients.get(session)?.end();
        res.writeHead(200, { "Content-Type": "application/x-ndjson", "Cache-Control": "no-store" });
        res.write('{"kind":"heartbeat"}\n');
        clients.set(session, res);
        const beat = setInterval(() => res.write('{"kind":"heartbeat"}\n'), 15000);
        beat.unref();
        res.on("close", () => {
          clearInterval(beat);
          if (clients.get(session) === res) clients.delete(session);
          for (const [id, item] of pending) if (item.client === res) { item.reject(uiError("ui_notice_unsupported", "Native TUI disconnected before showing result")); pending.delete(id); }
        });
        return;
      }
      if (req.method !== "POST") throw uiError("invalid_arguments", "IPC JSON POST required");
      const value = await body(req);
      if (req.url === "/rpc") {
        const result = await dispatch(value.method, value.params);
        return json(res, 200, { value: value.method === "session-owner" ? { ...result, native_attached: clients.has(value.params?.sessionId) } : result });
      }
      if (req.url === "/shown") {
        const item = pending.get(value.id);
        if (!item || item.session !== req.headers["x-thalamus-session"]) throw uiError("invalid_arguments", "Unknown native action receipt");
        pending.delete(value.id);
        if (value.error) item.reject(Object.assign(new Error(value.error.message), value.error));
        else if (["shown", "persisted"].includes(value.outcome)) item.resolve(value.outcome);
        else item.reject(uiError("ui_notice_unsupported", "Native action was not shown"));
        return json(res, 200, { acknowledged: value.id });
      }
      throw uiError("invalid_arguments", "Unknown IPC route");
    } catch (error) { if (!res.headersSent) json(res, 400, { error: wireError(error) }); else res.destroy(error); }
  });
  await new Promise((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  server.unref();
  const origin = `http://127.0.0.1:${server.address().port}`;
  await writeFile(file, JSON.stringify({ origin, token, launch }), { mode: 0o600, flag: "wx" });
  return {
    file,
    async journal(intent) {
      const path = join(root, `${launch}-${intent.command_id}.intent`);
      const temp = `${path}.tmp`;
      await writeFile(temp, JSON.stringify(intent), { mode: 0o600, flag: "wx", flush: true });
      await rename(temp, path);
    },
    async present(notice) {
      const client = clients.get(notice.target?.session);
      if (!client) return text(notice);
      const id = randomUUID();
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => { pending.delete(id); reject(uiError("ui_notice_unsupported", "Native action presentation deadline")); }, 2000);
        timer.unref();
        const done = (fn) => (value) => { clearTimeout(timer); fn(value); };
        pending.set(id, { resolve: done(resolve), reject: done(reject), session: notice.target.session, client });
        client.write(JSON.stringify({ kind: "action", value: { id, notice } }) + "\n");
      });
    },
    async close() {
      for (const client of clients.values()) client.end();
      for (const item of pending.values()) item.reject(uiError("ui_notice_unsupported", "UI bridge closed"));
      pending.clear();
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      await unlink(file).catch(() => {});
      for (const name of await readdir(root)) if (name.startsWith(`${launch}-`) && name.endsWith(".intent")) await unlink(join(root, name));
    },
  };
}

export async function ipcCall(endpoint, method, params = {}, session) {
  if (!/^http:\/\/127\.0\.0\.1:[0-9]+$/.test(endpoint.origin)) throw uiError("not_admitted", "IPC endpoint must be loopback");
  const response = await fetch(`${endpoint.origin}/rpc`, { method: "POST", redirect: "error", signal: AbortSignal.timeout(5000),
    headers: { Authorization: `Bearer ${endpoint.token}`, "Content-Type": "application/json", ...(session ? { "X-Thalamus-Session": session } : {}) },
    body: JSON.stringify({ method, params }) });
  const reply = await boundedJSON(response);
  if (reply.error) throw Object.assign(new Error(reply.error.message), reply.error);
  if (!response.ok) throw uiError("provider_unavailable", "IPC RPC failed");
  return reply.value;
}
export async function discoverUi(session, root = uiStateRoot()) {
  await privateDirectory(root);
  const matches = [];
  for (const name of await readdir(root)) {
    if (!name.endsWith(".json")) continue;
    try {
      const endpoint = await privateFile(join(root, name));
      const owner = await ipcCall(endpoint, "session-owner", { sessionId: session });
      if (owner.owned) matches.push(endpoint);
    } catch { /* Unreadable files and unreachable endpoints cannot claim this session. */ }
  }
  if (matches.length !== 1) throw uiError("not_admitted", "UI session owner absent or ambiguous");
  return matches[0];
}
export async function* nativeActions(endpoint, session, signal) {
  const response = await fetch(`${endpoint.origin}/actions`, { redirect: "error", signal,
    headers: { Authorization: `Bearer ${endpoint.token}`, "X-Thalamus-Session": session } });
  if (!response.ok) throw uiError("not_admitted", "Native action connection refused");
  yield* readLines(response.body, signal);
}
export async function nativeReceipt(endpoint, session, id, outcome, error) {
  const response = await fetch(`${endpoint.origin}/shown`, { method: "POST", redirect: "error", signal: AbortSignal.timeout(2000),
    headers: { Authorization: `Bearer ${endpoint.token}`, "X-Thalamus-Session": session, "Content-Type": "application/json" },
    body: JSON.stringify({ id, outcome, ...(error ? { error: wireError(error) } : {}) }) });
  const value = await boundedJSON(response);
  if (!response.ok || value.acknowledged !== id) throw uiError("ui_notice_unsupported", "Native receipt refused");
}
