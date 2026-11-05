import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { encode, failure, MAX_BYTES, within } from "../transport.mjs";

const exec = promisify(execFile);
const DISCOVERY_BYTES = 16_384;
const OPEN_DEADLINE_MS = 5_000;
const WATCH_DEADLINE_MS = 27_000;

export function discoveryPath(env = process.env) {
  return env.THALAMUS_HEAD_DISCOVERY_FILE
    ?? join(env.XDG_RUNTIME_DIR ?? join(homedir(), ".local", "share", "cortexkit"), "thalamus-pi-heads.json");
}

// Windows mode bits do not describe access. Require a protected discretionary
// access-control list owned by the current user, with no allow entry for another
// security identifier (including inherited entries).
async function ownerOnlyWindows(path) {
  const script = `$ErrorActionPreference = 'Stop'
$sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = Get-Acl -LiteralPath $env:THALAMUS_HEAD_ACL_PATH
if ($acl.GetOwner([System.Security.Principal.SecurityIdentifier]).Value -ne $sid.Value -or -not $acl.AreAccessRulesProtected) { exit 1 }
$ownerAllowed = $false
foreach ($rule in $acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier])) {
  if ($rule.AccessControlType -eq 'Allow') {
    if ($rule.IdentityReference.Value -ne $sid.Value) { exit 1 }
    $ownerAllowed = $true
  }
}
if (-not $ownerAllowed) { exit 1 }`;
  await exec("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command", script], {
    env: { ...process.env, THALAMUS_HEAD_ACL_PATH: path }, windowsHide: true, timeout: OPEN_DEADLINE_MS,
  });
}

// The module publishes {version: 1, origin, token} atomically and rotates the token
// on every boot. That credential opens sessions only; each successful open returns
// a session-scoped credential. A same-user shell can read the discovery file, so
// neither credential is a process identity proof.
export async function readDiscovery(path, {
  platform = process.platform, uid = process.getuid?.(), checkWindowsAcl = ownerOnlyWindows,
} = {}) {
  const before = await lstat(path);
  if (!before.isFile() || before.isSymbolicLink()) throw failure("unsafe_discovery");
  const file = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.dev !== before.dev || stat.ino !== before.ino) throw failure("unsafe_discovery");
    if (platform === "win32") await checkWindowsAcl(path);
    else if (uid === undefined || stat.uid !== uid || (stat.mode & 0o777) !== 0o600) throw failure("unsafe_discovery");
    const buffer = Buffer.alloc(DISCOVERY_BYTES + 1);
    let size = 0;
    while (size < buffer.length) {
      const { bytesRead } = await file.read(buffer, size, buffer.length - size, size);
      if (!bytesRead) break;
      size += bytesRead;
    }
    if (size > DISCOVERY_BYTES) throw failure("unsafe_discovery");
    const value = JSON.parse(buffer.subarray(0, size).toString("utf8"));
    const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(value?.origin ?? "");
    if (value?.version !== 1 || !match || Number(match[2]) < 1 || Number(match[2]) > 65535
        || typeof value.token !== "string" || !/^[\x21-\x7e]{1,4096}$/.test(value.token)) {
      throw failure("unsafe_discovery");
    }
    return { origin: new URL(value.origin).origin, token: value.token };
  } finally {
    await file.close();
  }
}

async function postOpen(credentials, payload, { fetchImpl, deadlineMs }, path = "/pi/open") {
  const request = { ...payload, protocol_version: 4, request_id: randomUUID() };
  const body = encode(request);
  const controller = new AbortController();
  const deadline = performance.now() + deadlineMs;
  const timer = setTimeout(() => controller.abort(), deadlineMs);
  try {
    return await within((async () => {
      const response = await fetchImpl(credentials.origin + path, {
        method: "POST", redirect: "error", signal: controller.signal,
        headers: { Authorization: `Bearer ${credentials.token}`, "Content-Type": "application/json", Accept: "application/json" }, body,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure(response.status === 401 ? "head_reopen_required" : "head_open_refused");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_head_reply");
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_BYTES) throw failure("invalid_head_reply");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      const reply = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      if (reply?.protocol_version !== 4 || reply.request_id !== request.request_id) throw failure("invalid_head_reply");
      if (reply.accepted === false) {
        const error = failure(/^[a-z][a-z0-9_]{0,63}$/.test(reply.reason ?? "") ? reply.reason : "invalid_head_reply");
        if (reply.detail?.field === "plan.compaction_item") error.field = "plan.compaction_item";
        throw error;
      }
      if (path === "/pi/open" && (typeof reply.lineage !== "string" || !reply.lineage
          || !Number.isSafeInteger(reply.first_ordinal) || reply.first_ordinal < 0
          || !/^[a-f0-9]{64}$/.test(reply.session_token ?? ""))) throw failure("invalid_head_reply");
      return reply;
    })(), deadline);
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}

// Connector interface: open(payload) -> the initial runner state; close() withdraws
// the connection. Credentials never leave this implementation. A connector is for
// one session only, with no arbitrary-route or caller-supplied-token escape hatch.
export function createHeadConnector({
  path = discoveryPath(), discover = readDiscovery, fetchImpl = fetch, deadlineMs = OPEN_DEADLINE_MS,
} = {}) {
  let session;
  let opening;
  let metadata;
  let credentials;
  let closed = false;
  async function attach() {
    const discovered = await discover(path);
    if (closed) throw failure("closed");
    const reply = await postOpen(discovered, metadata, { fetchImpl, deadlineMs });
    if (closed) throw failure("closed");
    const { session_token, ...state } = reply;
    credentials = { origin: discovered.origin, token: session_token };
    return state;
  }
  async function route(name, payload, deadline = deadlineMs) {
    return routePath(`/bridge/v4/shim/${name}`, payload, deadline);
  }
  async function routePath(path, payload, deadline = deadlineMs) {
    if (closed) throw failure("closed");
    if (!opening) throw failure("head_not_open");
    const snapshot = JSON.parse(encode(payload));
    if (snapshot.session_id !== undefined && snapshot.session_id !== session) throw failure("head_session_mismatch");
    snapshot.session_id = session;
    await opening;
    const previous = credentials;
    try {
      return await postOpen(previous, snapshot, { fetchImpl, deadlineMs: deadline }, path);
    } catch (error) {
      if (error?.code !== "head_reopen_required") throw error;
      // A boot invalidates every in-memory session credential. Concurrent route
      // failures share one discovery/open instead of fetching the plan repeatedly.
      if (credentials === previous) {
        credentials = undefined;
        opening = attach();
      }
      await opening;
      if (closed) throw failure("closed");
      return postOpen(credentials, snapshot, { fetchImpl, deadlineMs: deadline }, path);
    }
  }
  return {
    open(payload) {
      if (closed) return Promise.reject(failure("closed"));
      let snapshot;
      try { snapshot = JSON.parse(encode(payload)); } catch (error) { return Promise.reject(error); }
      if (typeof snapshot?.session_id !== "string" || !snapshot.session_id
          || (session !== undefined && session !== snapshot.session_id)) return Promise.reject(failure("head_session_mismatch"));
      session = snapshot.session_id;
      metadata ??= snapshot;
      opening ??= attach();
      return opening;
    },
    batch: (payload) => route("batch", payload),
    chunk: (payload) => route("chunk", payload),
    // The module holds an unchanged watch for up to 25 s before answering.
    watch: (payload) => route("watch", payload, WATCH_DEADLINE_MS),
    ride: (payload) => route("ride", payload),
    hold: (payload) => route("hold", payload),
    events: (payload) => route("events", payload),
    // A message the person typed, through the session's pre-user hooks.
    preUser: (payload, deadline) => route("pre_user", payload, deadline),
    // Answers whether this claim or a withdrawal won a pushed delivery or interrupt.
    claim: (payload) => routePath("/pi/push/claim", payload),
    // Reports the entry Pi stored a claimed delivery as.
    landed: (payload) => routePath("/pi/push/landed", payload),
    // Reports whether Pi's agent loop is running, so the module can end runs and
    // offer queued deliveries once Pi settles.
    state: (payload) => routePath("/pi/state", payload),
    // The model the person picked in Pi, which becomes the session's model.
    model: (payload) => routePath("/pi/model", payload),
    // At a run's start, the tools and system text that run must use, and whether an
    // installed change was read back.
    surface: (payload) => routePath("/pi/surface", payload),
    confirmSurface: (payload) => routePath("/pi/surface/confirm", payload),
    surfaceDiverged: (payload) => routePath("/pi/surface/diverged", payload),
    // Runs one plan tool call in the module. A call may take as long as its tool's own
    // reply limit, so the caller passes the deadline.
    tool: (payload, deadline) => routePath("/pi/tools/execute", payload, deadline),
    // Asks again for a call the module still runs (`pending`).
    waitTool: (payload, deadline) => routePath("/pi/tools/wait", payload, deadline),
    cancelTool: (payload) => routePath("/pi/tools/cancel", payload),
    // An auth plugin's account request or outcome report, relayed to routing under the
    // head's session scope. The caller passes its own deadline.
    routing: (payload, deadline) => routePath("/pi/routing", payload, deadline),
    // Before a model request: the session's compaction runs and the module answers the
    // request's render plan, or a refusal, or nothing for a session that doesn't compact.
    // The module may wait on its provider first, so the caller passes the deadline.
    step: (payload, deadline) => routePath("/pi/step", payload, deadline),
    // A model request the extension refused; the run ends with the reason.
    stepRefused: (payload) => routePath("/pi/step/refused", payload),
    // How long a model request's render took, for the module's log.
    stepRendered: (payload) => routePath("/pi/step/rendered", payload),
    // The text, checkpoint and cut of the compaction marker the module asked Pi to write.
    marker: (payload) => routePath("/pi/marker", payload),
    // A fresh open of the same session. The module keeps the session credential,
    // and the reply is its current state, as a probe after an outage needs.
    async reopen() {
      if (closed) throw failure("closed");
      if (!opening) throw failure("head_not_open");
      await opening.catch(() => {});
      opening = attach();
      return opening;
    },
    close() { closed = true; },
  };
}
