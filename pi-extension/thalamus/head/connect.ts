import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { encode, failure, MAX_BYTES, within } from "../transport.ts";
import type { CodedError } from "../transport.ts";
import type { QueueReply } from "../shim/queue.ts";
import type {
  ConfirmAnswer, ConfirmBody, DivergedBody, EventsBody, MarkerAnswer, OpenAnswer, OpenBody,
  OpenState, PreUserAnswer, PreUserBody, RoutingAnswer, RoutingBody, StepAnswer, StepBody, StepRefusedBody,
  StepRenderedBody, SurfaceAnswer, SurfaceBody, ToolCallKey, ToolExecuteBody, ToolReply, WatchBody, WindowState,
} from "../wire.ts";

const exec = promisify(execFile);
const DISCOVERY_BYTES = 16_384;
const OPEN_DEADLINE_MS = 5_000;
const WATCH_DEADLINE_MS = 27_000;
// A resync's last chunk replaces the session's whole history line in the module, and on
// a long history that takes the module minutes, not seconds (a 68,000-entry head took
// about 55 s). Given up on early, the request is sent again while the module finishes
// the first one, so every resync starts the next. The module works on until its reply
// either way; this bounds only how long a module that stopped answering keeps the
// session's queue waiting.
export const RESYNC_DEADLINE_MS = 600_000;

// Where the module listens and the credential a request carries: the boot's discovery
// token for an open, the session's own token after it.
export type Credentials = { origin: string; token: string };

// The module tells every head it starts where its discovery file is. Without that, the
// file is where the module keeps it in its default data folder,
// `<data home>/cortexkit/thalamus-harness/pi-heads.json`.
export function discoveryPath(env: NodeJS.ProcessEnv = process.env) {
  return env.THALAMUS_HEAD_DISCOVERY_FILE
    ?? join(env.XDG_DATA_HOME || join(homedir(), ".local", "share"), "cortexkit", "thalamus-harness", "pi-heads.json");
}

// Windows mode bits do not describe access. Require a protected discretionary
// access-control list owned by the current user, with no allow entry for another
// security identifier (including inherited entries).
async function ownerOnlyWindows(path: string) {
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
export async function readDiscovery(path: string, {
  platform = process.platform, uid = process.getuid?.(), checkWindowsAcl = ownerOnlyWindows,
}: { platform?: string; uid?: number; checkWindowsAcl?: (path: string) => Promise<unknown> } = {}): Promise<Credentials> {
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

// One request to a head route. The answer is the module's JSON, checked here only for its
// envelope and, for an open, for the fields the connector needs: it is untyped at this
// boundary, and `HeadConnection` gives each route's answer its declared type, whose
// fields each caller checks before use.
async function postOpen(credentials: Credentials, payload: Record<string, unknown>,
  { fetchImpl, deadlineMs }: { fetchImpl: typeof fetch; deadlineMs: number }, path = "/pi/open"): Promise<any> {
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
      const chunks: Uint8Array[] = [];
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
        const error: CodedError & { field?: string } = failure(/^[a-z][a-z0-9_]{0,63}$/.test(reply.reason ?? "") ? reply.reason : "invalid_head_reply");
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

export type ConnectorOptions = {
  path?: string;
  discover?: (path: string) => Promise<Credentials>;
  fetchImpl?: typeof fetch;
  deadlineMs?: number;
};

// One session's connection to the module, as the connector answers it.
export type HeadConnection = {
  open(payload: OpenBody): Promise<OpenState>;
  batch(payload: Record<string, unknown>): Promise<QueueReply>;
  chunk(payload: Record<string, unknown>): Promise<QueueReply>;
  watch(payload: WatchBody): Promise<WindowState>;
  ride(payload: Record<string, unknown>): Promise<unknown>;
  hold(payload: Record<string, unknown>): Promise<unknown>;
  events(payload: EventsBody): Promise<QueueReply>;
  preUser(payload: PreUserBody, deadline?: number): Promise<PreUserAnswer>;
  surface(payload: SurfaceBody): Promise<SurfaceAnswer>;
  confirmSurface(payload: ConfirmBody): Promise<ConfirmAnswer>;
  surfaceDiverged(payload: DivergedBody): Promise<unknown>;
  tool(payload: ToolExecuteBody, deadline?: number): Promise<ToolReply>;
  waitTool(payload: ToolCallKey, deadline?: number): Promise<ToolReply>;
  cancelTool(payload: ToolCallKey): Promise<ToolReply>;
  routing(payload: RoutingBody, deadline?: number): Promise<RoutingAnswer>;
  step(payload: StepBody, deadline?: number): Promise<StepAnswer>;
  stepRefused(payload: StepRefusedBody): Promise<unknown>;
  stepRendered(payload: StepRenderedBody): Promise<unknown>;
  marker(payload: Record<string, never>): Promise<MarkerAnswer>;
  reopen(): Promise<OpenState>;
  close(): void;
};

// Connector interface: open(payload) -> the initial runner state; close() withdraws
// the connection. Credentials never leave this implementation. A connector is for
// one session only, with no arbitrary-route or caller-supplied-token escape hatch.
export function createHeadConnector({
  path = discoveryPath(), discover = readDiscovery, fetchImpl = fetch, deadlineMs = OPEN_DEADLINE_MS,
}: ConnectorOptions = {}): HeadConnection {
  let session: string | undefined;
  let opening: Promise<OpenState> | undefined;
  let metadata: Record<string, unknown> | undefined;
  let credentials: Credentials | undefined;
  let closed = false;
  async function attach(): Promise<OpenState> {
    const discovered = await discover(path);
    if (closed) throw failure("closed");
    const reply: OpenAnswer = await postOpen(discovered, metadata!, { fetchImpl, deadlineMs });
    if (closed) throw failure("closed");
    const { session_token, ...state } = reply;
    credentials = { origin: discovered.origin, token: session_token };
    return state;
  }
  async function route(name: string, payload: object, deadline = deadlineMs) {
    return routePath(`/bridge/v4/shim/${name}`, payload, deadline);
  }
  async function routePath(path: string, payload: object, deadline = deadlineMs) {
    if (closed) throw failure("closed");
    if (!opening) throw failure("head_not_open");
    const snapshot = JSON.parse(encode(payload));
    if (snapshot.session_id !== undefined && snapshot.session_id !== session) throw failure("head_session_mismatch");
    snapshot.session_id = session;
    await opening;
    const previous = credentials!;
    try {
      return await postOpen(previous, snapshot, { fetchImpl, deadlineMs: deadline }, path);
    } catch (error) {
      if ((error as { code?: string } | null | undefined)?.code !== "head_reopen_required") throw error;
      // A boot invalidates every in-memory session credential. Concurrent route
      // failures share one discovery/open instead of fetching the plan repeatedly.
      if (credentials === previous) {
        credentials = undefined;
        opening = attach();
      }
      await opening;
      if (closed) throw failure("closed");
      return postOpen(credentials!, snapshot, { fetchImpl, deadlineMs: deadline }, path);
    }
  }
  return {
    open(payload) {
      if (closed) return Promise.reject(failure("closed"));
      let snapshot: Record<string, unknown> | null;
      try { snapshot = JSON.parse(encode(payload)); } catch (error) { return Promise.reject(error); }
      if (typeof snapshot?.session_id !== "string" || !snapshot.session_id
          || (session !== undefined && session !== snapshot.session_id)) return Promise.reject(failure("head_session_mismatch"));
      session = snapshot.session_id as string;
      metadata ??= snapshot;
      opening ??= attach();
      return opening;
    },
    batch: (payload) => route("batch", payload, payload.resync ? RESYNC_DEADLINE_MS : deadlineMs),
    chunk: (payload) => route("chunk", payload),
    // The module holds an unchanged watch for up to 25 s before answering.
    watch: (payload) => route("watch", payload, WATCH_DEADLINE_MS),
    ride: (payload) => route("ride", payload),
    hold: (payload) => route("hold", payload),
    events: (payload) => route("events", payload),
    // A message the person typed, through the session's pre-user hooks.
    preUser: (payload, deadline) => route("pre_user", payload, deadline),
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
