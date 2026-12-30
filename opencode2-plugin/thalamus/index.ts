// Thalamus's plugin for the module's shared OpenCode 2 server. The module creates and
// drives every session on this server; the plugin makes each model request carry only
// that session's plan: its system text, its tools, and the pre-user hooks on text the
// person types. Plan tools run in the module, through the provider that serves them.
//
// The module passes its endpoint address in THALAMUS_BRIDGE_URL and a token through an
// inherited pipe (THALAMUS_BRIDGE_TOKEN_FD), never the environment, which the shell
// tool would pass on. Every route names the OpenCode session it acts for; the module
// answers only for sessions it hosts.
import { randomUUID } from "node:crypto";
import { closeSync, readSync } from "node:fs";
import { createRequire } from "node:module";
import { isAbsolute, join } from "node:path";
import { fileQueue } from "./outbox.ts";
import type { QueuedReport, ReportKey, ReportQueue } from "./outbox.ts";
import type {
  Context,
  HostContext,
  PermissionEvaluation,
  PluginDefinition,
  SessionCompaction,
  SessionContext,
  SessionPrompt,
  StoredRow,
  ToolAfterEvent,
  ToolCallEvent,
  ToolContext,
  ToolEditor,
} from "./host.ts";
import { FORK_BASE_UNAVAILABLE, FORK_TOOL_REFUSAL, createBaseFiles, forkQuestionMessages, forkSuffix, forkToolResults, rebuildFromMarker } from "./fork.ts";
import type { BaseFiles, ForkBase } from "./fork.ts";
import { createRecorder, requestText } from "./record.ts";
import { createAsks, followsToolResult } from "./asks.ts";
import { createStitcher } from "./stitch.ts";
import type { Appended, Head, Held, Prepared, RenderedUnder } from "./stitch.ts";
import type { Gathered, Recorder } from "./record.ts";
import { compareWithPlan } from "./number.ts";
import type { NumbersCompared } from "./number.ts";
import { carriesRides, leavesOutHostNotes, placePlanNotes, RENDER_EPOCH_SECTION_SIGNS, renderWithPlan, trace, UNRECORDED_RENDER_EPOCH, withoutHostNotes, withoutMessages, withoutParts, withoutUnsignedReasoning, withRides, withRidesByCall } from "./render.ts";
import type { Clean, FailedEdit, Message } from "./render.ts";
import { conversionFor, restoreRow } from "./restore.ts";
import type { Conversion } from "./restore.ts";
import { installRouting, keptTurnNotes, rememberAccountChoice, rememberCache, rememberTurnNotes, toolCallStarted } from "./routing.ts";
import { installVaultOnce } from "./vault-accessor/index.ts";
import { withLimits, withOutputCap } from "./limits.ts";
import { clearChosenTier } from "./service-tier.ts";
import { createTrustCheck } from "./catalog-trust.ts";
import type { TrustCheck } from "./catalog-trust.ts";
import { createModelChanges } from "./model-change.ts";
import type { ModelChanges } from "./model-change.ts";
import { createSends } from "./sends.ts";
import { added, inventory, limitsKey, measure, overLimits, requestBytes, withNotes } from "./media.ts";
import type { MediaAnswer, MediaLimits, MediaSummary } from "./media.ts";
import { load } from "./vendor/compaction-view/index.mjs";
import type {
  ConfirmAnswer,
  ConfirmBody,
  ForkStep,
  HostPlan,
  ModuleCall,
  NotHosted,
  PlanItem,
  PlanTool,
  PreUserAnswer,
  Refused,
  Registered,
  Ride,
  Route,
  StepRenderedBody,
  Surface,
  SurfaceBody,
  ToolReply,
} from "./wire.ts";

// Only the module sees provider progress. Let it enforce silence and the
// two-minute fallback; the plugin guards the longest possible wait (tool-provider §4.4).
const UNDECLARED_CALL_MS = 24 * 60 * 60_000;
const FORK_CALL_MS = 10 * 60_000;
const REPLY_MARGIN_MS = 30_000;
// Use the module's warning for a lost call outcome (LOST in
// crates/thalamus-harness-module/src/head_tools/durable.rs).
const TOOL_OUTCOME_UNKNOWN = "this call may have run; check its effects before repeating it";
const ROUTE_MS = 10_000;
const VIEW_ACK_MS = 200;
// How long the plugin waits out a module outage. The plugin's link is the holder's listener,
// which stays the same while module instances come and go behind it, so waiting for the
// module is sending again on that link. Once a request fails with a refused or lost
// connection, a timeout or a 5xx (the holder answers `503 recovering` while no module
// instance is attached), every request waits until this long after that first failure,
// in place of its route's own deadline; past it a request fails `thalamus_unavailable`.
// Nothing is rendered without the module meanwhile: a model request's step waits too.
export const OUTAGE_MS = 5 * 60_000;
// The pause between attempts during an outage, doubling from the first up to the last,
// so a module that is back is found within a couple of seconds.
const RETRY_MS = 100;
const RETRY_MAX_MS = 2_000;
// The shortest time an attempt waits for the module's answer, whatever budget its caller
// had left. The module answers in tens of milliseconds, up to a second under load. A
// shorter attempt would time out while the module was still answering, and a timeout is
// taken for an outage, whose retries would send the same too-short attempt again until
// the outage's bound: on 16 Nov one step waited five minutes that way on a module that
// answered every attempt in 30 ms.
const ATTEMPT_MIN_MS = 2_000;
// What a test passes in place of the outage's bound, its pauses and its clock.
export type Waiting = {
  outageMs?: number; retryMs?: number; now?: () => number; sleep?: (ms: number) => Promise<unknown>;
  attemptMinMs?: number;
  // Where the plugin keeps each session's report queue (outbox.ts). Given, every request
  // tells the module the plugin keeps one, and step refusals and render reports go through
  // the queue; without it they are sent as before.
  outboxDir?: string;
  // Under the loader (loader/index.ts): headers every request carries, saying which loader
  // and version sent it, and a look at every answer, where the module names the version it
  // wants.
  headers?: () => Readonly<Record<string, string>>;
  observe?: (answer: object) => void;
};

// Where the plugin keeps its sessions' report queues: in the server's own state folder,
// which the module gives each server it starts and which outlives the server. A server
// without one keeps none.
export function outboxDirOf(env: NodeJS.ProcessEnv) {
  const state = stateDirOf(env);
  return state === undefined ? undefined : join(state, "thalamus-outbox");
}
// The server's own state folder, when it has one.
function stateDirOf(env: NodeJS.ProcessEnv) {
  const state = env.XDG_STATE_HOME;
  return typeof state === "string" && isAbsolute(state) ? state : undefined;
}
// One tool request's wait. The module answers each `execute` or `wait` within its own
// slice (under a minute), `pending` while the call still runs, so no request outlives
// the runtime's own fetch limit (Bun gives up after 360 s) however long a call is held.
const TOOL_REQUEST_MS = 120_000;
// How long a model request waits for the module's step answer. The module may first
// wait on its compaction provider's Setup answer (10 s) and then on a ride's answer
// (15 s), each bounded by the module, and maps the session's transcript; giving up
// sooner would refuse a step the module was still allowed to finish. A module test
// keeps this above the module's own bounds.
export const STEP_MS = 30_000;
// How long the module may take to run a typed message through the session's pre-user
// hooks. Text goes in only as the hooks answered it, so this covers one hook's whole
// allowed budget with room for the module's own work, up to the most the module accepts
// (10 s). A module test keeps it there.
export const PRE_USER_DEADLINE_MS = 10_000;
// Module failures that mean other work held the session or the store longer than the
// module waits for it: nothing is wrong, so the plugin asks again while its own wait for
// the answer lasts, pausing this long first.
const BUSY = new Set(["session_busy", "store_busy"]);
const BUSY_PAUSE_MS = 200;
// Step refusals the module decided and recorded itself.
const MODULE_REFUSALS = new Set(["compaction_unavailable", "host_relaunch_failed", "max_steps_reached", "output_limit_reached", "thalamus_submit_done"]);
// The tool that ends a structured-output run (llm-runner `submit_tool`): the module's
// answer to the run's first call of it says the run is over.
const SUBMIT_RESULT = "submit_result";
// Where the runner marks a message it delivered, in the prompt's metadata.
export const DELIVERY_KEY = "cortexkit_delivery";
// OpenCode 2 wraps plugin tools into its code-mode `execute` tool unless they opt out;
// plan tools are offered top level, under the runner's model-facing names.
const TOOL_OPTIONS = Object.freeze({ codemode: false });
// OpenCode hides tools registered under certain names before any hook runs, matching
// the registry key alone. For model ids containing `gpt-`, unless either id contains
// `oss` or `gpt-4`, it hides `edit` and `write`; otherwise it hides `patch`
// (`packages/core/src/tool/model-policy.ts` in 2.4.1 and 2.4.2). Plan tools are registered
// under `registryKey(name)`, which no policy names, and every request offers them under
// the runner's model-facing names: OpenCode hands `context` a fresh copy of each registered
// definition keyed by its registry key, matches the hook's tools to registrations by
// object identity before key, offers each under the hook's key and dispatches it to its
// registration (`session/model-request.ts`, the same in 2.3.2, 2.4.1 and 2.4.2). The request name
// is what the model, `execute.before` and the stored call see; only `execute.after`
// sees the registry key.
const REGISTRY_PREFIX = "thalamus_";
export function registryKey(name: string) {
  return REGISTRY_PREFIX + name;
}

// A tool's definition as the provider is offered it.
type OfferedTool = SessionContext["tools"][string];

// The request's tools: each definition, in plan order, as OpenCode's copy of its
// registration, moved to the model-facing name and given that definition, so the
// request carries this session's description and schema, never another session's
// registration of the same name. The copies are the request's own, so setting them
// changes nothing else. Null when one of them isn't registered.
function requestTools(offered: SessionContext["tools"],
  definitions: Iterable<[string, Pick<OfferedTool, "description" | "input">]>): SessionContext["tools"] | null {
  const tools: SessionContext["tools"] = {};
  for (const [name, definition] of definitions) {
    const copy = Object.hasOwn(offered, registryKey(name)) ? offered[registryKey(name)] : undefined;
    if (!copy) return null;
    copy.description = definition.description;
    copy.input = definition.input;
    tools[name] = copy;
  }
  return tools;
}

function failure(code: string) {
  return Object.assign(new Error(code), { code });
}

// The module answered a request's media ask with a view it has applied: the request is
// rendered again in full under it (`context`).
const MEDIA_RERENDER = "thalamus_media_rerender";

// The module's failure code from an `{accepted: false, reason}` answer, or null for any
// other answer. A reason that isn't a plain code is named only as a module failure.
function moduleFailure(answer: unknown): string | null {
  const refused = answer as Partial<Refused> | null | undefined;
  if (refused?.accepted !== false) return null;
  return typeof refused.reason === "string" && /^[a-z_]{1,64}$/.test(refused.reason) ? refused.reason : "thalamus_module_failed";
}

// How long a model request's render took, as the plugin reports it to the module: the
// wait on the module's answer and the view the request rendered from. `missing` names the
// plan notes whose anchor message the request didn't carry, and `cached` whether the
// rows kept below the session's compaction marker came from the plugin's cache.
type Timing = {
  wait_ms: number;
  view_version: number | null;
  missing: string[];
  cached: boolean;
  // Where the render's time went, in microseconds by part (`StepRenderedBody.parts_us`).
  parts_us?: Record<string, number>;
  // Set for a render that is being recorded (record.ts): what it gathers for its record.
  record?: Gathered;
  // The request's numbers by counting on, compared with its plan's (`StepRenderedBody.numbers`).
  numbers?: NumbersCompared;
  // Set by a full render: keeps the request it sent, so the session's next request can be
  // joined to it (`keepRendered`). It is run after the hook has returned.
  keep?: () => void;
  // Whether the request had anything to ask the module for.
  asked?: StepRenderedBody["asked"];
  // Set for a request that isn't sent, since its model isn't the chosen one any more.
  superseded?: true;
  // Whether the request went out joined from the session's last one, or why not.
  joined?: StepRenderedBody["joined"];
  // Set for a fork's request, which renders its head's plan: an edit it can't render is
  // never reported to the module, since the view is the head's.
  fork?: true;
  // Set once the request has asked the module about its media with a ride
  // (`checkMedia`): a request rendered again under the view that ride brought, and still
  // over a limit, asks for the module's last resort instead of riding again.
  media_rode?: true;
};

// How one answered request to the module went, kept by the answer it returned: the
// microseconds until the response's headers arrived, to read its body and to parse it,
// and the body's length in characters.
// `holder` is what the holder in front of the module says the request spent there: receiving
// the request's body after its head, and waiting for the module's answer.
type Exchange = { headers_us: number; body_us: number; parse_us: number; chars: number; holder?: { body_us: number; forward_us: number } };
// A response header's whole number of microseconds, when it carries one.
function micros(response: Response, name: string) {
  const value = Number(response.headers?.get?.(name) ?? NaN);
  return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}
const exchanges = new WeakMap<object, Exchange>();
// The microseconds since `from`, a `performance.now()` reading.
const microsSince = (from: number) => Math.round((performance.now() - from) * 1000);

/** `rows`, kept below a summary marker, rebuilt as OpenCode would build them for `model`. */
function restoredBelow(rows: readonly StoredRow[], model: SessionContext["model"], conversion: Conversion): Message[] {
  return rows.flatMap((row) => restoreRow(row, model, "restored", conversion));
}

// The messages a render hands back to OpenCode: OpenCode's own message objects, copies of
// them with parts replaced, and inserted text messages, all in the shapes OpenCode itself
// builds. So OpenCode's own message type is asserted here rather than checked.
function asRequestMessages(messages: readonly Message[]): SessionContext["messages"] {
  return messages as SessionContext["messages"];
}

// The id of the newest stored message a model request carries: OpenCode gives each message
// built from a stored row that row's id, except a tool result (which follows its call's
// message), an instruction update and an effort marker, so it is the last id listed.
export function newestId(messages: readonly Message[] | undefined): string | undefined {
  for (let at = (messages?.length ?? 0) - 1; at >= 0; at--) {
    const id = messages![at]?.id;
    if (typeof id === "string" && id) return id;
  }
  return undefined;
}

// The text of the hidden prompt the runner posts to restart a cut step (opencode2.rs).
const RESTART_PROMPT = "[Thalamus resumes the interrupted turn]";

// The ids of the hidden restart prompts a model request carries, oldest first. The runner
// posts one as the newest user message when it resumes a cut run, and steers may follow it,
// so only the user messages after the request's last other message are read: a request's
// work follows its tail, never its whole window.
export function restartTriggersOf(messages: readonly Message[] | undefined): string[] {
  const found: string[] = [];
  for (let at = (messages?.length ?? 0) - 1; at >= 0 && messages![at]!.role === "user"; at--) {
    const { id, content } = messages![at]!;
    if (!id) continue;
    const restarts = typeof content === "string" ? content === RESTART_PROMPT
      : Array.isArray(content) && content.some((part) => part.type === "text" && part.text === RESTART_PROMPT);
    if (restarts) found.push(id);
  }
  return found.reverse();
}

// OpenCode 2 runs a plugin's setup once per project folder, but the token pipe can be
// read only once, so every copy of the plugin in the process shares one read.
const LINK = Symbol.for("thalamus.opencode2.link");

// Where the module's endpoint listens, and the token every request carries.
export type Link = { readonly url: string; readonly token: string };
// The process-wide slot the link is kept in.
const shared = globalThis as { [LINK]?: Link };

type TokenFfi = {
  dlopen(path: string, definitions: {
    ReadFile: { args: ["ptr", "ptr", "u32", "ptr", "ptr"]; returns: "i32" };
    GetLastError: { args: []; returns: "u32" };
    CloseHandle: { args: ["ptr"]; returns: "i32" };
  }): {
    symbols: {
      ReadFile(handle: number, buffer: number, length: number, count: number, overlapped: null): number;
      GetLastError(): number;
      CloseHandle(handle: number): number;
    };
    close(): void;
  };
  ptr(buffer: Uint8Array | Uint32Array): number;
};

// The inherited Windows value is a Win32 HANDLE, not a Node file descriptor.
export function readWindowsToken(handle: number, ffi: TokenFfi = createRequire(import.meta.url)("bun:ffi")) {
  const buffer = Buffer.alloc(513);
  const count = new Uint32Array(1);
  const kernel = ffi.dlopen("kernel32.dll", {
    ReadFile: { args: ["ptr", "ptr", "u32", "ptr", "ptr"], returns: "i32" },
    GetLastError: { args: [], returns: "u32" },
    CloseHandle: { args: ["ptr"], returns: "i32" },
  });
  let size = 0;
  try {
    while (true) {
      const rest = buffer.subarray(size);
      if (!kernel.symbols.ReadFile(handle, ffi.ptr(rest), rest.length, ffi.ptr(count), null)) {
        // ReadFile reports ERROR_BROKEN_PIPE at EOF on an anonymous pipe.
        if (kernel.symbols.GetLastError() === 109) break;
        throw failure("invalid_launch_settings");
      }
      if (count[0] === 0) break;
      size += count[0];
      if (size > 512) throw failure("invalid_launch_settings");
    }
  } finally {
    try { kernel.symbols.CloseHandle(handle); } finally { kernel.close(); }
  }
  const token = buffer.subarray(0, size).toString("latin1").trim();
  if (!/^[0-9a-f]{64}$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

// The token is read once per process and its descriptor closed, so no tool started
// later inherits it.
export function readToken(fd: number) {
  if (process.platform === "win32") return readWindowsToken(fd);
  const chunks: Buffer[] = [];
  const buffer = Buffer.alloc(513);
  let size = 0;
  try {
    while (true) {
      const count = readSync(fd, buffer, 0, buffer.length, null);
      if (count === 0) break;
      size += count;
      if (size > 512) throw failure("invalid_launch_settings");
      chunks.push(Buffer.from(buffer.subarray(0, count)));
    }
  } finally {
    try { closeSync(fd); } catch {}
  }
  const token = Buffer.concat(chunks).toString("latin1").trim();
  if (!/^[0-9a-f]{64}$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

export function linkFromEnv(env: NodeJS.ProcessEnv): Link {
  const shared_ = shared[LINK];
  if (shared_) return shared_;
  const url = env.THALAMUS_BRIDGE_URL;
  const fd = Number(env.THALAMUS_BRIDGE_TOKEN_FD);
  if (typeof url !== "string" || !/^http:\/\/127\.0\.0\.1:\d+$/.test(url) || !Number.isSafeInteger(fd)) {
    throw failure("invalid_launch_settings");
  }
  const link = Object.freeze({ url, token: readToken(fd) });
  shared[LINK] = link;
  return link;
}

export function createClient(link: Link, fetchImpl: typeof fetch = fetch, {
  outageMs = OUTAGE_MS, retryMs = RETRY_MS, now = () => performance.now(), attemptMinMs = ATTEMPT_MIN_MS,
  sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms)), outboxDir, headers: extra, observe,
}: Waiting = {}): ModuleCall {
  // The outage in progress: when its first failure was seen. One for the link, whatever
  // route met it.
  let outage: { since: number } | null = null;
  let pastOutages = 0;
  // Cancels the module couldn't be told during an outage, sent once it answers again.
  const cancels: { path: Route; text: string }[] = [];
  function answered() {
    if (!outage) return;
    pastOutages += now() - outage.since;
    outage = null;
    for (const queued of cancels.splice(0)) void send(queued.path, queued.text, ROUTE_MS, "queue").catch(() => {});
  }
  // One attempt. A refused or lost connection, a timeout and a 5xx are what an outage is
  // made of; any other answer means the module (or the holder in front of it) answered.
  async function attempt(path: Route, text: string, ms: number) {
    const signal = AbortSignal.timeout(Math.max(1, Math.ceil(ms)));
    let response: Response;
    const sent = performance.now();
    const headers = { ...extra?.(), authorization: `Bearer ${link.token}`, "content-type": "application/json" };
    try {
      response = await fetchImpl(link.url + path, {
        method: "POST",
        headers,
        body: text,
        signal,
      });
    } catch (error) {
      throw outageFailure(error);
    }
    if (response.status >= 500) {
      await response.body?.cancel().catch(() => {});
      throw outageFailure(failure(`module_http_${response.status}`));
    }
    answered();
    if (!response.ok) throw failure(`module_http_${response.status}`);
    const headers_us = microsSince(sent);
    try {
      const reading = performance.now();
      const body = await response.text();
      const body_us = microsSince(reading);
      const parsing = performance.now();
      const answer = decodeReply(body);
      if (answer !== null && typeof answer === "object") {
        observe?.(answer);
        const exchange: Exchange = { headers_us, body_us, parse_us: microsSince(parsing), chars: body.length };
        const [held, forwarded] = [micros(response, "x-thalamus-holder-body-us"), micros(response, "x-thalamus-holder-forward-us")];
        if (held !== undefined && forwarded !== undefined) exchange.holder = { body_us: held, forward_us: forwarded };
        exchanges.set(answer, exchange);
      }
      return answer;
    } catch (error) {
      // A body cut off by a lost connection or the timeout, not one the module wrote wrong.
      throw error instanceof SyntaxError ? error : outageFailure(error);
    }
  }
  // Waits for `pending` (which must not reject), but no longer than until `budget`.
  async function before(pending: Promise<unknown>, budget: number | undefined): Promise<void> {
    if (budget === undefined) return void await pending;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(failure("deadline")), Math.max(0, budget - now()));
    });
    try {
      await Promise.race([pending, late]);
    } finally {
      clearTimeout(timer);
    }
  }
  // `text` is sent as it is on every attempt: a request sent again is the same bytes. With
  // `budget` (a time on this client's clock) nothing waits past it, the queue and an outage's
  // retries included, and no attempt starts after it: the caller has stopped waiting then.
  async function send(path: Route, text: string, ms: number, retry: Retry, session?: string, budget?: number): Promise<any> {
    // Successful drains and other sessions' replies prove link reachability, not
    // progress on these fixed request bytes. They cannot renew this request's budget.
    let failedAt: number | undefined;
    // A direct step report describes a request already finished or given up. Without
    // a durable queue, it shares the link's remaining budget rather than holding the
    // turn for another outage bound; past that bound it still makes one attempt.
    const report = path === "/oc2/step/refused" || path === "/oc2/step/rendered";
    const deadline = () => (report ? outage!.since : failedAt!) + outageMs;
    let tried = false;
    for (let pause = retryMs; ; pause = Math.min(pause * 2, RETRY_MAX_MS)) {
      // A session's report queue reaches the module before any other request of that
      // session after the plugin loads and after each outage, a request sent again
      // included.
      if (session !== undefined && !drained.has(session)) await before(drain(session).catch(() => {}), budget);
      const since = report ? outage?.since : failedAt;
      const left = since === undefined ? Infinity : deadline() - now();
      if (budget !== undefined && now() >= budget) throw failure("deadline");
      try {
        // During an outage an attempt waits at most what is left of it; past its deadline
        // a request still makes one attempt, which is how the module's return is found. A
        // request that was sent before only looks once more, briefly.
        // Either way it waits at least `attemptMinMs`, unless its caller stops waiting before.
        const wait = Math.max(attemptMinMs, Math.min(ms, left > 0 ? left : tried ? RETRY_MAX_MS : ms));
        tried = true;
        return await attempt(path, text, budget === undefined ? wait : budget - now());
      } catch (error) {
        if (!isOutage(error)) throw error;
        failedAt ??= now();
        if (!outage) {
          outage = { since: now() };
          // The module may be another instance once it answers again: each session's
          // queue goes to it first.
          drained.clear();
        }
        if (retry === "queue") {
          cancels.push({ path, text });
          return { accepted: true, queued: true };
        }
        if (retry === "once") throw error;
        if (now() >= deadline()) throw outageFailure(failure("thalamus_unavailable"));
        await sleep(Math.min(pause, Math.max(0, deadline() - now()), Math.max(0, (budget ?? Infinity) - now())));
      }
    }
  }
  // Each request gets its own request id when it is made, and every attempt of it sends
  // that same id: a route with effects answers a repeat of an id with the answer it gave
  // (the module's `answer_once`) rather than acting twice. A body that already names one
  // keeps it.
  // Each session's report queue, the sessions whose queue reached the module since the
  // last outage, and what the module's step answers last named for each session: the store
  // they came from, the run of the last step with how many of its steps were answered,
  // whether the step asked last was answered, and the renders reported since.
  const queues = new Map<string, ReportQueue>();
  const drained = new Set<string>();
  const draining = new Map<string, Promise<void>>();
  // Sessions whose report was kept while their queue was being sent: it goes with another
  // send right after.
  const drainAgain = new Set<string>();
  const drainRetries = new Map<string, { pause: number; timer?: ReturnType<typeof setTimeout> }>();
  const named = new Map<string, { epoch?: string; run: string; steps: number; answered: boolean; renders: number }>();
  const queueOf = (session: string) => {
    let queue = queues.get(session);
    if (!queue) queues.set(session, queue = fileQueue(join(outboxDir!, `${encodeURIComponent(session)}.jsonl`)));
    return queue;
  };
  const namedOf = (session: string) => {
    let seen = named.get(session);
    if (!seen) named.set(session, seen = { run: "", steps: 0, answered: false, renders: 0 });
    return seen;
  };
  // Sends the session's whole queue and drops what the module acknowledged. One at a time
  // per session; a report kept meanwhile goes with the next. A module that no longer knows
  // the session can never apply its reports, so they are dropped.
  function drain(session: string): Promise<void> {
    let running = draining.get(session);
    if (running) {
      drainAgain.add(session);
      return running;
    }
    running = (async () => {
      // `draining` holds this promise before the queue is read, so that a failed read clears it.
      await undefined;
      try {
        const queue = queueOf(session);
        const entries = queue.entries();
        const reply = await send("/oc2/outbox", JSON.stringify({ session_id: session, request_id: randomUUID(), outbox: 1, entries }),
          ROUTE_MS, "once");
        queue.settle(entries, reply?.managed === false ? entries.map(() => ({ refused: "not_hosted" })) : reply?.acks);
        drained.add(session);
      } finally {
        draining.delete(session);
        if (drainAgain.delete(session)) void drain(session).catch(() => {});
        retryDrain(session);
      }
    })();
    draining.set(session, running);
    return running;
  }
  // A queue that can't be read now can hold reports.
  function isEmpty(queue: ReportQueue) {
    try {
      return queue.entries().length === 0;
    } catch {
      return false;
    }
  }
  // A turn can finish without asking for another model step. Keep its durable reports
  // moving after an outage even then, and stop polling once every report is acknowledged.
  function retryDrain(session: string) {
    const retry = drainRetries.get(session);
    if (isEmpty(queueOf(session))) {
      if (retry?.timer) clearTimeout(retry.timer);
      drainRetries.delete(session);
      return;
    }
    if (retry?.timer) return;
    const next = retry ?? { pause: 1_000 };
    next.timer = setTimeout(() => {
      next.timer = undefined;
      void drain(session).catch(() => {});
    }, next.pause);
    next.timer.unref?.();
    next.pause = Math.min(next.pause * 2, 10_000);
    drainRetries.set(session, next);
  }
  // Keeps a report in the session's queue, keyed by the run and step it is about, and sends
  // the queue. A refusal of a step the module answered names that step; one of a step it
  // never answered names no run, and the module takes it as the run in progress when it
  // was made. Nothing waits for the module.
  function report(session: string, kind: QueuedReport["kind"], body: Record<string, unknown>) {
    const seen = namedOf(session);
    const queue = queueOf(session);
    const made = Date.now();
    let key: ReportKey;
    if (kind === "rendered") key = { run_id: seen.run, step: seen.steps, attempt: seen.renders++ };
    else if (seen.answered) key = { run_id: seen.run, step: seen.steps, attempt: 0 };
    else key = { run_id: "", step: made, attempt: 0 };
    if (kind === "refused") {
      try {
        key.attempt = queue.entries().filter((entry) => entry.kind === kind
          && entry.key?.run_id === key.run_id && entry.key?.step === key.step).length;
      } catch {
        // How many there are can't be read now. The time keeps this one's key its own.
        key.attempt = made;
      }
    }
    const { session_id: _session, ...fields } = body;
    queue.add({ ...fields, kind, key, store_epoch: seen.epoch, made_at_ms: made });
    void drain(session).catch(() => {});
    return { accepted: true, queued: true };
  }
  const call = (async (path: Route, body: unknown, ms = ROUTE_MS) => {
    const fields = body !== null && typeof body === "object" && !Array.isArray(body) ? body as Record<string, unknown> : undefined;
    if (path === "/oc2/step/rendered" && fields?.ack_view === true) {
      // The request is already rendered. A bookkeeping attempt never waits for the outbox.
      return attempt(path, JSON.stringify(withRequestId(body)), VIEW_ACK_MS);
    }
    const id = typeof fields?.session_id === "string" ? fields.session_id : undefined;
    const session = outboxDir !== undefined ? id : undefined;
    const step = path === "/oc2/surface" && fields?.step === true;
    // The provider request waits behind an account choice, so its caller's deadline bounds
    // all of it. A report waits an outage out like most routes.
    const budget = path === "/oc2/routing" && (fields?.op === "account_for" || fields?.op === "continue_billing") ? now() + ms : undefined;
    // A media ask (media.ts) is a second exchange about the request the last step
    // answered: it leaves that step's run key in place, so a refusal that follows still
    // names the run whose request it refuses.
    const mediaAsk = fields?.ask !== undefined;
    // Until a step of the run is answered, a refusal names no run: the module takes it as
    // the run in progress when it was made. That holds from a prompt's admission on, since
    // the run it starts may send its first request without asking.
    if (id !== undefined && path === "/oc2/surface" && !mediaAsk) namedOf(id).answered = false;
    let answer;
    if (session === undefined) {
      // Without a report queue a refusal goes at once, naming the run whose step was
      // answered last, when one was.
      const seen = id === undefined ? undefined : named.get(id);
      const sent = path === "/oc2/step/refused" && seen?.answered && fields!.run_id === undefined ? { ...fields, run_id: seen.run } : body;
      answer = await send(path, JSON.stringify(withRequestId(sent)), ms, retryOf(path, sent), undefined, budget);
    } else {
      if (path === "/oc2/step/refused") return report(session, "refused", fields!);
      if (path === "/oc2/step/rendered") return report(session, "rendered", fields!);
      // Every request says the plugin keeps a report queue.
      answer = await send(path, JSON.stringify({ ...withRequestId(body) as object, outbox: 1 }), ms, retryOf(path, body), session, budget);
    }
    if (step && !mediaAsk && id !== undefined) {
      const seen = namedOf(id);
      if (typeof answer?.store_epoch === "string") seen.epoch = answer.store_epoch;
      const run = answer?.report?.run_id;
      if (typeof run === "string") {
        if (run !== seen.run) Object.assign(seen, { run, steps: 0 });
        seen.steps += 1;
        seen.renders = 0;
        seen.answered = true;
      }
    }
    return answer;
  }) as ModuleCall;
  call.outageMs = () => pastOutages + (outage ? now() - outage.since : 0);
  return call;
}

// `body` with a fresh request id after its own fields, when it is an object without one.
function withRequestId(body: unknown) {
  if (body === null || typeof body !== "object" || Array.isArray(body) || "request_id" in body) return body;
  return { ...body, request_id: randomUUID() };
}

// How a route's request is sent again when it meets an outage: `wait` sends it again
// until the module answers or the outage's deadline passes; `once` never (an execute
// without its durable key, which the module could run twice); `queue` keeps it and sends
// it once the module answers again (a cancel).
type Retry = "wait" | "once" | "queue";
function retryOf(path: Route, body: unknown): Retry {
  if (path === "/oc2/tools/execute") return typeof (body as { call_key?: unknown } | null)?.call_key === "string" ? "wait" : "once";
  if (path === "/oc2/tools/cancel") return "queue";
  // Asked while a model request waits: a module that can't answer leaves the request
  // refused as it would have been.
  if (path === "/oc2/step/render_failed" || path === "/oc2/step/failed") return "once";
  return "wait";
}

// Marks `error` as one of the failures an outage is made of.
const OUTAGE = Symbol("thalamus.outage");
function outageFailure<T>(error: T): T {
  if (error !== null && typeof error === "object") Object.defineProperty(error, OUTAGE, { value: true });
  return error;
}
function isOutage(error: unknown) {
  return error !== null && typeof error === "object" && (error as { [OUTAGE]?: boolean })[OUTAGE] === true;
}

// A syntax error reading the reply can hide an executed call. A preparation error
// before the request was sent cannot, and neither error should be retried as an outage.
const undecodableReplies = new WeakSet<Error>();
function decodeReply(body: string) {
  try {
    return JSON.parse(body);
  } catch (error) {
    if (error instanceof SyntaxError) undecodableReplies.add(error);
    throw error;
  }
}
function toolReplyLost(error: unknown) {
  return isOutage(error) || (error instanceof Error && undecodableReplies.has(error));
}

function deadline(tool: PlanTool, args: unknown) {
  const reply = tool.reply;
  if (!reply || !Number.isSafeInteger(reply.max_ms)) return UNDECLARED_CALL_MS + REPLY_MARGIN_MS;
  const max = reply.max_ms!;
  const hold = reply.hold_argument;
  if (!hold) return max + REPLY_MARGIN_MS;
  const value = (args as Record<string, unknown> | undefined)?.[hold.name];
  const ms = Number.isSafeInteger(value) && (value as number) >= 1 ? value as number : hold.default_ms;
  return Math.min(ms + hold.grace_ms, max) + REPLY_MARGIN_MS;
}

// A tool result as OpenCode 2 takes it from a plugin tool, and one item of its content.
type HostToolResult = Awaited<ReturnType<ToolContextExecute>>;
type ToolContextExecute = Parameters<ToolEditor["add"]>[0]["execute"];
type HostToolContent = Exclude<NonNullable<HostToolResult["content"]>, string>[number];

// A provider's result in OpenCode 2's tool-result shape (`{content}`): text and files in
// order. OpenCode 2's `output` field means structured output, so text goes in `content`.
// `result` is whatever the provider answered (`native_tools::Outcome::Completed`), so
// each shape is checked before it is used.
// Keep the selection in sync with the runner's `tool_result::Content::of` byte count.
export function toolResult(result: unknown): HostToolResult {
  const given = result as { output?: unknown; content?: unknown } | null | undefined;
  if (typeof result === "string") return { content: result };
  if (typeof given?.output === "string") return { content: given.output };
  if (Array.isArray(given?.content)) {
    const content = (given.content as unknown[]).flatMap((item): HostToolContent[] => {
      const part = item as { type?: unknown; text?: unknown; data?: unknown; mimeType?: unknown } | null | undefined;
      if (part?.type === "text" && typeof part.text === "string") return [{ type: "text" as const, text: part.text }];
      if (part?.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string") {
        return [{ type: "file" as const, uri: `data:${part.mimeType};base64,${part.data}`, mime: part.mimeType }];
      }
      return [];
    });
    // OpenCode stores the word `undefined` for an empty list, and the model reads that.
    // For an empty text it sends its own words, "(no tool output)", to every provider.
    return { content: content.length > 0 ? content : [{ type: "text", text: "" }] };
  }
  return { content: JSON.stringify(result) };
}

function completedToolResult(result: unknown): HostToolResult {
  const given = result as { isError?: unknown; error?: unknown } | null | undefined;
  const answer = toolResult(result);
  if (given?.isError !== true && !(given?.error != null && typeof given.error === "object" && !Array.isArray(given.error))) return answer;
  // OpenCode's plugin API marks a tool as failed on rejection. Its failed tool
  // state has an error message, not the content and file fields of a success.
  const content = answer.content;
  throw new Error(typeof content === "string" ? content : content?.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n"));
}

function inputSchema(tool: PlanTool) {
  const schema = tool.input_schema ?? { type: "object", properties: {} };
  // Only catalog tools have a schema digest; leave caller-authored submit_result alone.
  return typeof tool.schema_digest === "string" && schema.type === "object" && !Object.hasOwn(schema, "properties")
    ? { ...schema, properties: {} }
    : schema;
}

// The view library, loaded once, for cleaning a reply of the model's own tag notation.
let library: ReturnType<typeof load> | undefined;
async function libraryClean(): Promise<Clean> {
  library ??= load();
  const loaded = await library;
  // The library's rule goes by plan version: 6 is the first that keeps a reply's own section signs.
  return (text, epoch) => {
    const plan_version = epoch >= RENDER_EPOCH_SECTION_SIGNS ? 6 : 5;
    const answer = loaded.call("clean_reply_for_plan", { plan_version, text }) as { ok?: { text: string } } | undefined;
    if (!answer?.ok) throw failure("thalamus_clean_failed");
    return answer.ok.text;
  };
}

export type ThalamusOptions = {
  call: ModuleCall;
  clean?: () => Promise<Clean>;
  onError?: (error: unknown) => void;
  now?: () => number;
  // Writes step records while its switch file says so (record.ts); none records nothing.
  recorder?: Recorder;
  // Where fork bases are written so a fork outlives this server (fork.ts); none writes
  // nothing.
  baseFiles?: BaseFiles;
  // The permission action plan tools are registered under. Under the loader the server's
  // permission rules deny every action but this one, so a project folder that lost this
  // plugin is offered no tool at all; without the loader no rule names it, and tools
  // register as before.
  toolPermission?: string;
  // Whether the model list the server was started with may still be used; none checks nothing.
  untrusted?: TrustCheck;
  // What the module says of a request while the turn's model changes; the hooks on the
  // way out and after a failure read it. None ignores such changes.
  changes?: ModelChanges;
};

// A registration OpenCode answers for a tool transform, which removes it.
type Registration = Awaited<ReturnType<HostContext["tool"]["transform"]>>;
// A plan tool as this plugin registers it with OpenCode.
type Executable = Parameters<ToolEditor["add"]>[0] & { readonly name: string };

export function createThalamus({
  call,
  clean = libraryClean,
  onError = (error) => process.stderr.write(`thalamus: ${(error as Error | undefined)?.message ?? error}\n`),
  now = Date.now,
  recorder,
  baseFiles,
  toolPermission,
  untrusted,
  changes,
}: ThalamusOptions) {
  // Each tool's definition as the server offers it, so a changed one is registered
  // again. OpenCode keeps one definition per name for the whole server. A definition is
  // recorded here only once the registration carrying it was added and reloaded: one that
  // failed part way is still missing, and the next request registers it again.
  const registered = new Map<string, { value: string; tool: PlanTool }>();
  // Per session, the plan tools its newest model request offered, by name. A call runs
  // the one executable registered under its tool's name, which carries the definition of
  // whichever session registered that name last; the call's own session's definition is
  // read from here instead, so another session's plan never changes how long it waits.
  const allowed = new Map<string, Map<string, PlanTool>>();
  // Per session, the tools a plan change applied in the middle of the running run removed
  // (`mid_run_removed_tools`), as the module's newest full answer named them. A call to one
  // still goes to the module, which refuses it with the sentence saying the tool was
  // removed; the model may still call it from earlier steps of the same run.
  const removedMidRun = new Map<string, Set<string>>();
  // Per session, what the module's answer to the last request that asked said about the
  // run: a request that goes out without asking uses them again, since they change only
  // where a request asks. Only these members are kept, never the answer's system text,
  // tools or plan, and only for the sessions asked most lately.
  type RunFacts = Pick<Surface, "turn_notes" | "plan_notes" | "cache" | "limits">;
  const lastAsked = new Map<string, RunFacts>();
  const unrecordedView = new Map<string, number>();
  const LAST_ASKED_KEPT = 256;
  const keepAsked = (session: string, surface: Surface) => {
    lastAsked.delete(session);
    lastAsked.set(session, { turn_notes: surface.turn_notes, plan_notes: surface.plan_notes, cache: surface.cache, limits: surface.limits });
    if (lastAsked.size > LAST_ASKED_KEPT) lastAsked.delete(lastAsked.keys().next().value!);
  };
  // The cache policy of the run a prompt starts, from the module's answer at its admission.
  // A run's first request may go out without asking, and then uses the facts of the last
  // request that asked, so those take the new run's policy too: a plan change that only
  // changed the policy reaches the run from its first request. A module that lists none
  // (one older than this plugin) changes nothing.
  const takeRunCache = (session: string, cache: Surface["cache"] | undefined) => {
    if (cache === undefined) return;
    rememberCache(session, cache);
    const facts = lastAsked.get(session);
    if (facts) facts.cache = cache;
  };
  // The output cap for the run a prompt starts, when routing chose it for the run's model
  // and account (`limits.output_exact`), from the module's answer at the prompt's
  // admission: a run's first request may go out without asking, and then asks for this
  // cap exactly. An admission answer without such a cap leaves the kept facts as they
  // are; any other cap comes only with a step's answer.
  const takeRunLimits = (session: string, limits: Surface["limits"] | undefined) => {
    if (limits?.output_exact !== true) return;
    const facts = lastAsked.get(session);
    if (facts) facts.limits = limits;
  };
  // Per session, the stored messages its requests leave out, from the module's latest
  // answer (`Surface.excluded_message_ids`). Only sessions a restart cut have any, so
  // nothing is evicted: a request that goes out without asking must still leave them out.
  // A plugin started anew asks at the session's first request and learns the list again.
  const excluded = new Map<string, Set<string>>();
  // Per session, what the module said about which requests must ask it (asks.ts).
  const asks = createAsks();
  // Per session, the sends the module delivered with the results of the tool calls
  // answered since the session's last request, by call id (`ToolReply.rides`). The next
  // request carries those results for the first time and appends each send's text to
  // its result. A request that asks is told the same rides in the module's plan, so
  // these are for the request that doesn't ask. Kept for the sessions answered most
  // lately.
  const answeredRides = new Map<string, Map<string, Ride[]>>();
  const ANSWERED_RIDES_KEPT = 256;
  const keepRides = (session: string, call: string, rides: Ride[]) => {
    const calls = answeredRides.get(session) ?? new Map<string, Ride[]>();
    answeredRides.delete(session);
    calls.set(call, rides);
    answeredRides.set(session, calls);
    if (answeredRides.size > ANSWERED_RIDES_KEPT) answeredRides.delete(answeredRides.keys().next().value!);
  };
  // What a settled tool call's answer said for the request that follows it: whether
  // that request must ask the module (`step_asks`), and the sends delivered with this
  // call's result (`rides`). Also called by a replay of recorded requests, which runs no
  // tool and says here what the module's answer would have said.
  const toolAnswered = (session: string, call: string | undefined, reply: Pick<ToolReply, "step_asks" | "rides"> | null | undefined) => {
    asks.toolSettled(session, typeof reply?.step_asks === "string" ? reply.step_asks : undefined, call);
    const rides = (Array.isArray(reply?.rides) ? reply.rides : []).filter((ride) => typeof ride?.text === "string");
    if (call !== undefined && rides.length > 0) keepRides(session, call, rides);
  };
  // What the module said, admitting a prompt, about the first request of the run the
  // prompt starts: a reason it must ask, or none (`Surface.run_start`). Also called by a
  // replay of recorded requests, which admits no prompt. `generation` and `tools` are the
  // plan generation and the tools the admission answered with. The kept request went out
  // with the previous run's: a plan change can apply between the two (a flush, a refresh
  // applied at once, a change the run's start commits), and a run's own tools can differ
  // (one with structured output adds a tool its next run drops). The run's first request
  // is then not joined from the kept one.
  const promptAdmitted = (session: string, runStart: Surface["run_start"], generation?: number, tools?: readonly { name: string }[]) => {
    const keptGeneration = stitcher.generation(session);
    const keptTools = stitcher.toolNames(session);
    const names = tools?.map((tool) => tool.name);
    const changed = Number.isSafeInteger(generation) && keptGeneration !== undefined && keptGeneration !== generation ? "plan_changed"
      : names !== undefined && keptTools !== undefined && names.join("\n") !== keptTools.join("\n") ? "tools_changed"
        : undefined;
    asks.admitted(session, runStart, changed);
  };
  // A structured-output run ends at its counted `submit_result` call. OpenCode starts each
  // call as its part finishes streaming, so a call the model emitted after
  // `submit_result` starts after it: it waits here for that answer, then goes to the
  // module, which answers it skipped without running it. `submitting` holds each
  // session's latest `submit_result` in flight.
  const submitting = new Map<string, Promise<void>>();
  // The sessions whose run the module said is over (`run_over` on a call's answer). The
  // next model request of such a session is refused with no provider call, which ends
  // OpenCode's turn; the module has already ended the run. Cleared when the session's
  // next prompt is admitted.
  const runOver = new Set<string>();
  // The prompt supplies an attempt identity, not just the fork's session. The module
  // also checks the assistant row on execute, so an old callback cannot join a new ask.
  const forkRuns = new Map<string, { run_id: string; question: string; step?: number }>();
  // The registration the server offers `registered` from.
  let registration: Registration | undefined;
  // Registrations to remove once a later one is in place: the one it replaces, and any
  // that failed part way and so may or may not be installed. The later one carries every
  // tool in `registered`, so removing these leaves the server offering exactly that.
  const superseded: (Registration | undefined)[] = [];
  // Registrations run one at a time. Each one carries every tool registered so far plus
  // its own changes, so two at once would each leave out the other's changes.
  let registering: Promise<void> = Promise.resolve();

  function definition(tool: PlanTool) {
    return JSON.stringify([tool.description ?? "", inputSchema(tool), tool.reply ?? null]);
  }

  function executable(tool: PlanTool): Executable {
    return {
      name: registryKey(tool.name),
      description: typeof tool.description === "string" ? tool.description : "",
      // The provider's own JSON schema for the tool's input, passed through.
      input: inputSchema(tool) as Executable["input"],
      options: toolPermission === undefined ? { ...TOOL_OPTIONS } : { ...TOOL_OPTIONS, permission: toolPermission },
      async execute(input: unknown, context: ToolContext | undefined) {
        if (context?.signal?.aborted) throw failure("cancelled");
        const session_id = context?.sessionID;
        const call_id = context?.id;
        const fork = session_id === undefined ? undefined : forkRuns.get(session_id);
        if (fork) {
          if (!fork.step) return toolResult(FORK_TOOL_REFUSAL);
          let answer;
          try {
            answer = await call("/oc2/tools/execute", {
              session_id, call_id, message_id: context?.messageID, tool: tool.name, args: input ?? {},
              run_id: fork.run_id, step: fork.step,
            }, FORK_CALL_MS + REPLY_MARGIN_MS);
          } catch (error) {
            return toolResult(toolReplyLost(error) ? TOOL_OUTCOME_UNKNOWN : FORK_TOOL_REFUSAL);
          }
          if (answer?.accepted === false) return toolResult(FORK_TOOL_REFUSAL);
          if (answer?.result?.outcome === "completed") return completedToolResult(answer.result.result);
          if (answer?.result?.outcome === "outcome_unknown") return toolResult(TOOL_OUTCOME_UNKNOWN);
          return toolResult(FORK_TOOL_REFUSAL);
        }
        // The call's durable key: OpenCode 2 has no id of its own for a call, and a model
        // may reuse a call id in a later step, so the key names the assistant message too.
        // The module derives the same key from the stored message.
        const call_key = context?.messageID && call_id ? `${context.messageID}/${call_id}` : undefined;
        let posted = false;
        const cancel = () => {
          if (posted) void call("/oc2/tools/cancel", { session_id, call_id, call_key }).catch(onError);
        };
        context?.signal?.addEventListener?.("abort", cancel, { once: true });
        // The auth plugins read the running call through the routing accessor's
        // `tool_wait()`, to keep the session's cache warm while it waits.
        const finished = toolCallStarted(session_id);
        let settled = false;
        // A call that starts while a `submit_result` of its session is in flight goes on
        // only once that answer is back; a `submit_result` itself becomes the one later
        // calls wait for.
        const before = session_id === undefined ? undefined : submitting.get(session_id);
        let submitted: (() => void) | undefined;
        if (session_id !== undefined && tool.name === SUBMIT_RESULT) {
          const done = new Promise<void>((resolve) => { submitted = resolve; });
          const after = (before ?? Promise.resolve()).then(() => done);
          submitting.set(session_id, after);
          void after.then(() => { if (submitting.get(session_id) === after) submitting.delete(session_id); });
        }
        try {
          if (before) await before;
          if (context?.signal?.aborted) throw failure("cancelled");
          // The reply limit is the one the call's own session's plan declares; the
          // registered definition stands in only for a session no request was seen of.
          const own = (session_id === undefined ? undefined : allowed.get(session_id)?.get(tool.name)) ?? tool;
          // The call's own reply limit counts only time the module could answer: an outage
          // the call waits through doesn't use it up.
          const until = now() + deadline(own, input);
          const away = call.outageMs?.() ?? 0;
          posted = true;
          let reply = await call("/oc2/tools/execute",
            { session_id, call_id, call_key, tool: tool.name, args: input ?? {} }, TOOL_REQUEST_MS);
          // The call still runs in the module: ask again until it settles or its own limit
          // passes. One that its provider holds (until a person consents, say) has no limit.
          let held = false;
          while (reply?.pending === true) {
            if (context?.signal?.aborted) throw failure("cancelled");
            held ||= reply.held === true;
            const remaining = held ? Infinity : until + ((call.outageMs?.() ?? 0) - away) - now();
            if (remaining <= 0) {
              cancel();
              if (call_key !== undefined) return toolResult(TOOL_OUTCOME_UNKNOWN);
              throw failure("deadline");
            }
            reply = await call("/oc2/tools/wait", { session_id, call_id, call_key },
              Math.min(TOOL_REQUEST_MS, remaining));
          }
          settled = true;
          if (session_id !== undefined) toolAnswered(session_id, call_id || undefined, reply);
          if (session_id !== undefined && reply?.run_over === true) runOver.add(session_id);
          if (reply?.accepted === false) throw failure(reply.reason ?? "tool_refused");
          const outcome = reply?.result;
          if (outcome?.outcome === "completed") return completedToolResult(outcome.result);
          if (outcome?.outcome === "cancelled" && !context?.signal?.aborted) {
            throw Object.assign(new Error("The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it."), outcome);
          }
          if (outcome?.outcome === "outcome_unknown" && outcome.code === "provider_route_closed") {
            throw Object.assign(new Error("The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it."), outcome);
          }
          if (outcome?.outcome === "provider_error" && outcome.code === "call_not_run") {
            throw Object.assign(new Error(outcome.message), outcome);
          }
          throw failure(JSON.stringify(outcome ?? { outcome: "invalid_reply" }));
        } catch (error) {
          if (call_key !== undefined && posted && !settled && !context?.signal?.aborted && toolReplyLost(error)) {
            return toolResult(TOOL_OUTCOME_UNKNOWN);
          }
          throw error;
        } finally {
          // A call whose answer never came (a deadline, a cancel, the module away) may
          // have left something waiting that nobody said.
          if (posted && !settled && session_id !== undefined) asks.toolSettled(session_id, "tool_answer_unknown");
          submitted?.();
          finished();
          context?.signal?.removeEventListener?.("abort", cancel);
        }
      },
    };
  }

  // Register any tool the surface names that isn't registered with this definition yet,
  // then reload so the server offers it from this request on.
  function ensure(ctx: HostContext, tools: readonly PlanTool[]) {
    const attempt = registering.then(() => register(ctx, tools));
    registering = attempt.catch(() => {});
    return attempt;
  }

  async function register(ctx: HostContext, tools: readonly PlanTool[]) {
    const next = new Map(registered);
    let changed = false;
    for (const tool of tools) {
      const value = definition(tool);
      if (next.get(tool.name)?.value === value) continue;
      next.set(tool.name, { value, tool });
      changed = true;
    }
    if (!changed) return;
    const all = [...next.values()].map(({ tool }) => executable(tool));
    const added = await ctx.tool.transform((editor) => {
      for (const tool of all) {
        if (editor.get(tool.name)) editor.remove(tool.name);
        editor.add({ ...tool, input: structuredClone(tool.input) });
      }
    });
    try {
      await ctx.tool.reload();
    } catch (error) {
      superseded.push(added);
      throw error;
    }
    // Only now is the new registration known to be offered. The one it replaces was
    // kept until here, so a failure above left the server offering what it did before.
    if (registration) superseded.push(registration);
    registration = added;
    for (const [name, entry] of next) registered.set(name, entry);
    // A registration that can't be removed now is tried again after the next one; until
    // then the new one decides, as OpenCode applies registrations in the order they were
    // added.
    for (const old of superseded.splice(0)) {
      try {
        await old?.dispose?.();
      } catch (error) {
        superseded.push(old);
        onError(error);
      }
    }
  }

  // The session's surface: its plan's system text and tools. A session the module
  // doesn't host is refused: this server serves none. A module that failed to answer
  // refuses with its own failure code instead, never as "not hosted", and one that was
  // busy is asked again while the request's wait for the answer lasts.
  // With `step`, the surface of a model request: the module runs the session's
  // compaction first and answers the view's render plan, or refuses the request. `model`
  // is the model the request goes to, which tells the module whether the request can carry
  // turn notes, and which form a plan note takes on its provider's protocol. `newest` is
  // the newest stored message the request carries: when the module already stores it,
  // it has nothing to bring in from OpenCode before answering.
  async function surfaceOf(sessionID: string, step = false, model: SessionContext["model"] | undefined = undefined,
    newest: string | undefined = undefined, timing: Timing | undefined = undefined, held: Held | undefined = undefined,
    afterTool = false, freshResults: boolean | undefined = undefined, run_id?: string, restartTriggers?: string[]) {
    // A request's `at_ms` is when it is rendered, by OpenCode's clock: its reply is
    // stamped later, which is how the module knows the view it was produced under.
    const body: SurfaceBody = step ? { session_id: sessionID, step: true, at_ms: Date.now() } : { session_id: sessionID };
    if (step && typeof model?.id === "string" && model.id) body.model = model.id;
    if (step && typeof model?.providerID === "string" && model.providerID) body.provider = model.providerID;
    if (step && typeof model?.variant === "string" && model.variant) body.variant = model.variant;
    if (step && newest !== undefined) body.newest = newest;
    if (step && restartTriggers?.length) body.restart_triggers = restartTriggers;
    if (step && held !== undefined) body.held = held;
    if (step && afterTool) body.after_tool = true;
    if (step && held !== undefined && freshResults !== undefined) body.fresh_results = freshResults;
    if (run_id !== undefined) body.run_id = run_id;
    const until = now() + (step ? STEP_MS : ROUTE_MS);
    let answer = await call("/oc2/surface", body, until - now());
    let failed = moduleFailure(answer);
    // Asked again only while a whole attempt still fits after the pause; otherwise the
    // busy answer is the step's.
    while (failed !== null && BUSY.has(failed) && until - now() >= BUSY_PAUSE_MS + ATTEMPT_MIN_MS) {
      await new Promise((resolve) => setTimeout(resolve, BUSY_PAUSE_MS));
      answer = await call("/oc2/surface", body, until - now());
      failed = moduleFailure(answer);
    }
    if (failed !== null) throw failure(failed);
    // How the answer's own request went, for the render's report.
    const exchange = answer !== null && typeof answer === "object" ? exchanges.get(answer) : undefined;
    if (timing && exchange) {
      timing.parts_us = { headers: exchange.headers_us, body: exchange.body_us, parse: exchange.parse_us, answer_chars: exchange.chars };
      if (exchange.holder) Object.assign(timing.parts_us, { holder_body: exchange.holder.body_us, holder_forward: exchange.holder.forward_us });
    }
    const surface = answer as Surface | NotHosted | undefined;
    if (surface?.managed !== true) throw failure("thalamus_session_not_hosted");
    if (typeof surface.refused === "string") throw failure(surface.refused);
    const leftOut = Array.isArray(surface.excluded_message_ids) ? surface.excluded_message_ids.filter((id) => typeof id === "string") : [];
    if (leftOut.length > 0) excluded.set(sessionID, new Set(leftOut));
    else excluded.delete(sessionID);
    const tools = Array.isArray(surface.tools) ? surface.tools.filter((tool) => typeof tool?.name === "string") : [];
    return { ...surface, tools };
  }

  // A request's tool list is fixed before its `context` hook runs, so the session's plan
  // tools are registered when each prompt is admitted, ahead of the run's requests, with
  // the tools a pending plan change adds, which the run's first request may install.
  async function admit(ctx: HostContext, sessionID: string) {
    const surface = await surfaceOf(sessionID);
    runOver.delete(sessionID);
    promptAdmitted(sessionID, surface.run_start, surface.generation, surface.tools);
    takeRunCache(sessionID, surface.cache);
    takeRunLimits(sessionID, surface.limits);
    const ahead = Array.isArray(surface.register_tools)
      ? surface.register_tools.filter((tool) => typeof tool?.name === "string")
      : [];
    await ensure(ctx, [...surface.tools, ...ahead]);
  }

  // Each model request of a hosted session carries exactly its plan's system text and
  // tools, with this session's own definitions: OpenCode keeps one definition per name for
  // every session in the folder, and the request takes the definitions the hook leaves.
  // A refused request never reaches the model, and OpenCode leaves no message behind
  // that would end the run. So the module is told why, and ends the run with that
  // reason once OpenCode reports the session idle. Refusals the module made itself are
  // already recorded there.
  async function context(ctx: HostContext, event: SessionContext) {
    // The request's render is timed from here to the hook's return; `timing` gets the
    // part spent waiting on the module's answer, which includes any wait on the session's
    // compaction provider, and the view the request rendered from.
    // A recorded render keeps the request as it was handed over, taken before the render
    // is timed and before anything changes it.
    const recordDir = recorder?.wanted(event.sessionID);
    const input = recordDir === undefined ? undefined : requestText(event);
    const started = now();
    const timing: Timing = { wait_ms: 0, view_version: null, missing: [], cached: false };
    const fork = forkRuns.get(event.sessionID);
    if (recordDir !== undefined) timing.record = {};
    // What the hook was handed, put back before a request is rendered a second time.
    const original = { messages: event.messages, system: event.system, tools: event.tools, options: event.options };
    try {
      if (runOver.has(event.sessionID)) throw failure("thalamus_submit_done");
      // Checked again as the request leaves (sends.ts). Refused here, the module learns the
      // reason and the run ends with it.
      const refusal = await untrusted?.();
      if (refusal) throw refusal;
      // A view edit the request can't render is reported. When the module then serves the
      // view differently (without that part's replaces, or with no view), the request is
      // rendered again in full under the new plan, with nothing kept to join to. At most
      // twice: the module's record only moves from none to a skip to no view.
      for (let round = 0; ; round++) {
        try {
          await render(ctx, event, timing);
          break;
        } catch (error) {
          // A media ask brought a view the module has applied: the request is rendered
          // again in full under it, once (`checkMedia`).
          const rerender = (error as { code?: unknown } | null)?.code === MEDIA_RERENDER;
          if (!rerender && (round >= 2 || !(await renderFailed(event.sessionID, error, timing)))) throw error;
          Object.assign(event, original);
          stitcher.forget(event.sessionID);
          lastAsked.delete(event.sessionID);
        }
      }
      if (timing.superseded) return;
      // The request carries the results of every call answered before it.
      answeredRides.delete(event.sessionID);
    } catch (error) {
      const thrown = error as { code?: unknown; message?: unknown; detail?: unknown } | null | undefined;
      const code = typeof thrown?.code === "string" ? thrown.code : "thalamus_step_failed";
      if (!MODULE_REFUSALS.has(code)) {
        // `detail` names what failed, such as which message a trace couldn't account for,
        // so the module's log can say it; message ids only, never message text. An error
        // that carries its own `detail` (a media refusal's limit, or none) sends that.
        const detail = thrown !== null && typeof thrown === "object" && "detail" in thrown
          ? (typeof thrown.detail === "string" ? thrown.detail : undefined)
          : typeof thrown?.message === "string" ? thrown.message.slice(0, 300) : undefined;
        // A request refused although it had nothing to ask the module for says so.
        const unasked = timing.asked && timing.asked.must === undefined ? { unasked: true } : {};
        const run = fork ? { run_id: fork.run_id } : {};
        await call("/oc2/step/refused", { session_id: event.sessionID, reason: code, ...(detail !== undefined ? { detail } : {}), ...run, ...unasked }).catch(() => {});
      }
      throw error;
    }
    let ackUs: number | undefined;
    if (!fork && !timing.fork && timing.view_version !== null
      && unrecordedView.get(event.sessionID) === timing.view_version) {
      const began = performance.now();
      try {
        const answer = await call("/oc2/step/rendered", {
          session_id: event.sessionID, ack_view: true, view_version: timing.view_version,
        });
        if (answer?.view_recorded !== true) throw failure("view_unrecorded");
        unrecordedView.delete(event.sessionID);
      } catch {
        console.warn("Thalamus could not acknowledge the rendered view; sending the request anyway.");
      }
      ackUs = Math.round((performance.now() - began) * 1000);
    }
    // Sent after the hook has returned and never awaited, so the report holds no request
    // up; a report that fails is dropped. The only part of a render the plugin reuses from
    // an earlier request is the rows kept below a compaction marker (`keptBelow`), and
    // `cached` says whether this one did.
    const report: StepRenderedBody = {
      session_id: event.sessionID, elapsed_ms: now() - started, wait_ms: timing.wait_ms,
      entries: Array.isArray(event.messages) ? event.messages.length : 0,
      view_version: timing.view_version, cached: timing.cached,
    };
    if (timing.parts_us) report.parts_us = timing.parts_us;
    if (ackUs !== undefined) (report.parts_us ??= {}).view_ack = ackUs;
    if (timing.numbers) report.numbers = timing.numbers;
    if (timing.asked) report.asked = timing.asked;
    if (recordDir !== undefined) {
      const { surface, rows, below } = timing.record!;
      recorder!.write(recordDir, { session: event.sessionID, at_ms: Date.now(), input: input!, output: requestText(event), surface, rows, below });
    }
    if (timing.missing.length) report.plan_notes_missing = timing.missing;
    setTimeout(() => {
      Promise.resolve().then(async () => {
        // A fully rendered request is kept here, once it is on its way, so keeping it adds
        // nothing to the time the hook holds the request.
        timing.keep?.();
        if (timing.joined) report.joined = timing.joined;
        return call("/oc2/step/rendered", report, ROUTE_MS);
      }).catch(() => {});
    }, 0);
  }

  // Tells the module about a view edit the request couldn't render (`FailedEdit`, thrown
  // by render.ts), and answers whether the module now serves the view differently, so the
  // request is worth rendering again. Only a failure one replace caused is reported, with
  // its message and part: a message the trace can't account for may be a race with
  // OpenCode's store, and must never cost the session its view. A fork renders its head's
  // plan and leaves the head's view alone.
  async function renderFailed(session: string, error: unknown, timing: Timing): Promise<boolean> {
    const thrown = error as { code?: unknown; edit?: FailedEdit } | null | undefined;
    const edit = thrown?.edit;
    if (thrown?.code !== "plan_stale" || timing.fork || timing.view_version === null || !edit?.mid || !edit.part) return false;
    try {
      const answer = await call("/oc2/step/render_failed", { session_id: session, view_version: timing.view_version, edit });
      return answer?.retry === true;
    } catch {
      return false;
    }
  }

  async function render(ctx: HostContext, event: SessionContext, timing: Timing) {
    // The request as OpenCode handed it over, without the messages a restart left behind
    // (`withoutMessages`), so nothing below (stitching, counting numbers, the kept
    // request) sees them. The list is the one the module last answered; an answer below
    // can change it.
    const given: readonly Message[] = event.messages;
    let handed: readonly Message[] = withoutMessages(given, excluded.get(event.sessionID));
    event.messages = asRequestMessages(handed);
    const forkRun = forkRuns.get(event.sessionID);
    if (forkRun) {
      timing.fork = true;
      if (handed.findLast((message) => message.role === "user" && message.id)?.id !== forkRun.question) {
        throw failure("fork_not_asking");
      }
      const started = now();
      const surface = await surfaceOf(event.sessionID, true, event.model, undefined, timing, undefined, false, undefined, forkRun.run_id);
      timing.wait_ms = now() - started;
      if (surface.run_id !== forkRun.run_id || !surface.fork || !surface.step) throw failure("fork_not_asking");
      if (timing.record) timing.record.surface = surface;
      await renderFork(ctx, event, surface.fork, surface, timing.record);
      forkRun.step = surface.step;
      return;
    }
    const asked = now();
    const newest = newestId(event.messages);
    const route = routeOf(event);
    const selection = selectionOf(event);
    changes?.forget(event.sessionID);
    // What this request appends to the session's last one, and the numbers counting gives
    // it, worked out from the request alone before the module is asked.
    const prepared = stitcher.prepare(event.sessionID, undefined, handed, route);
    // A recorded request is rendered in full (record.ts): it tells the module nothing it
    // holds, so the answer is never short, and it always asks.
    const recorded = timing.record !== undefined;
    // Whether this request has anything to ask the module for.
    const joinable = !recorded && !("not" in prepared) && prepared.held !== undefined;
    const appended = joinable ? handed.slice(handed.length - (prepared as Prepared).tail) : [];
    const decided = asks.decide(event.sessionID, appended, joinable, selection);
    const reported: NonNullable<StepRenderedBody["asked"]> = decided.must === undefined ? { bytes: decided.bytes } : { must: decided.must, bytes: decided.bytes };
    timing.asked = reported;
    // Nothing to ask for, and the module said to act on that: the request goes out now,
    // built as from a short answer that names no send and changes nothing. The module
    // hears of it in the report sent after the request has gone.
    const kept = lastAsked.get(event.sessionID);
    if (decided.must === undefined && joinable && kept !== undefined && asks.acts(event.sessionID)) {
      const held = prepared as Prepared;
      reported.unasked_at_ms = Date.now();
      if (held.under.generation !== null) reported.generation = held.under.generation;
      asks.sent(event.sessionID, decided, undefined, selection);
      return renderShort(ctx, event, handed, kept, { tail: [] }, held, newest, timing, answeredRides.get(event.sessionID));
    }
    // The hidden prompts that restarted a cut step (`restartTriggersOf`), sent so the
    // runner can verify the exact id it posted.
    const restartTriggers = restartTriggersOf(given);
    // A request that follows a tool result says so: it is never its run's first, even when
    // the run's first one went out without asking.
    const known = excluded.get(event.sessionID)?.size;
    const held = recorded || "not" in prepared ? undefined
      : prepared.held && known ? { ...prepared.held, left_out: known } : prepared.held;
    const surface = await surfaceOf(event.sessionID, true, event.model, newest, timing, held,
      followsToolResult(appended), joinable ? appended.some((message) => message.role === "tool") : undefined, undefined, restartTriggers);
    timing.wait_ms = now() - asked;
    // The request won't be sent, so it's left as OpenCode built it. The next one may be for
    // another provider: it asks, and is rendered in full.
    if (changes?.answered(event.sessionID, surface)) {
      timing.superseded = true;
      stitcher.forget(event.sessionID);
      lastAsked.delete(event.sessionID);
      return;
    }
    // Whether the answer is short or full, and before the transport hooks read it.
    rememberAccountChoice(event.sessionID, surface.account_choice);
    // An answer can change the list of messages a restart left behind: the first answer a
    // plugin started anew gets lists them all. The request is then built without the
    // messages the answer lists, before anything is rendered or kept. The module never
    // answers short over a tail that holds a listed message, since the joined request
    // would carry it.
    const leftOut = withoutMessages(given, excluded.get(event.sessionID));
    if (leftOut !== handed && (leftOut.length !== handed.length || leftOut.some((message, index) => message !== handed[index]))) {
      if (!("not" in prepared) && surface.held?.same === true && surface.plan === undefined) throw failure("thalamus_short_answer_over_excluded");
      handed = leftOut;
      event.messages = asRequestMessages(leftOut);
    }
    // A fork's request is rebuilt from its head's and never joined: it keeps nothing.
    asks.sent(event.sessionID, decided, surface.fork ? undefined : surface.asks, selection);
    if (!surface.fork && Number.isSafeInteger(surface.view_version)) {
      if (surface.ack_view === true) unrecordedView.set(event.sessionID, surface.view_version!);
      else if (surface.ack_view === false) unrecordedView.delete(event.sessionID);
    }
    if (surface.fork) lastAsked.delete(event.sessionID);
    else keepAsked(event.sessionID, surface);
    // A short answer: the module found the kept request still leads this one, and left
    // out what the plugin holds. The request goes out joined.
    if (!("not" in prepared) && surface.held?.same === true && surface.plan === undefined) {
      if (timing.record) timing.record.surface = surface;
      const rides = surface.held.rides ? new Map(Object.entries(surface.held.rides)) : undefined;
      return renderShort(ctx, event, handed, surface, surface.held, prepared, newest, timing, rides);
    }
    if (timing.record) timing.record.surface = surface;
    // The session's stored rows, as OpenCode answers them now.
    const stored = async () => {
      const answered = await ctx.session.context({ sessionID: event.sessionID });
      if (timing.record) timing.record.rows = answered;
      return answered;
    };
    // Each part of the render after the module's answer is timed: `lap` ends the part
    // called `name` now and adds its microseconds to the report.
    const parts = (timing.parts_us ??= {});
    let lapped = performance.now();
    const lap = (name: string) => {
      const at = performance.now();
      parts[name] = (parts[name] ?? 0) + Math.round((at - lapped) * 1000);
      lapped = at;
    };
    timing.view_version = Number.isSafeInteger(surface.view_version) ? surface.view_version! : null;
    // A fork's request is the head's last request rebuilt, with the fork's own messages
    // after it.
    if (surface.fork) {
      timing.fork = true;
      stitcher.forget(event.sessionID);
      return renderFork(ctx, event, surface.fork, surface, timing.record);
    }
    // The lowering rules the plan's view renders by. A session without a view's epoch
    // renders by the rules every request was rendered by before epochs were recorded.
    const epoch = Number.isSafeInteger(surface.render_epoch) ? surface.render_epoch! : UNRECORDED_RENDER_EPOCH;
    const notesOut = leavesOutHostNotes(Boolean(surface.plan), epoch);
    // The session's live turn notes, which the auth plugin reads through the routing
    // accessor's `turn_notes()` when it writes this request. The module has already taken
    // them out of the plan's rides, so none is appended to its tool result here.
    rememberTurnNotes(event.sessionID, surface.turn_notes);
    // The cache policy the request's run renders under, which the auth plugin reads
    // through the accessor's `cache()` when it writes this request.
    rememberCache(event.sessionID, surface.cache);
    allowed.set(event.sessionID, new Map(surface.tools.map((tool) => [tool.name, tool])));
    if (surface.mid_run_removed_tools && surface.mid_run_removed_tools.length > 0) {
      removedMidRun.set(event.sessionID, new Set(surface.mid_run_removed_tools));
    } else {
      removedMidRun.delete(event.sessionID);
    }
    const offered: SessionContext["tools"] = event.tools ?? {};
    const planned = requestTools(offered, surface.tools.map((tool) => [tool.name, {
      description: typeof tool.description === "string" ? tool.description : "",
      input: structuredClone(inputSchema(tool)) as OfferedTool["input"],
    }]));
    if (!planned) {
      // Registered now for the next request; this one can't carry them. A plan change
      // offered for install is reported not installed, so it stays pending (and a
      // required one stops the run).
      await ensure(ctx, surface.tools);
      if (surface.install === true) {
        await confirm(event.sessionID, surface.generation, false, "plan_tools_unregistered");
      }
      throw failure("thalamus_plan_tools_unregistered");
    }
    // The plan's system text replaces OpenCode's own prompt, and a plan without any sends
    // none: OpenCode's agent prompt describes its own harness, which a sealed session
    // never runs.
    event.system = typeof surface.system_text === "string" ? [{ type: "text", text: surface.system_text }] : [];
    lap("head");
    // A session whose plan names a compaction provider renders from its view's plan.
    let rows: StoredRow[] | undefined;
    // The compaction marker the request is built from, if any.
    let marker: string | null = null;
    if (surface.plan) {
      rows = await stored();
      lap("rows");
      timing.numbers = countedNumbers(event.sessionID, event.messages, rows, surface.plan);
      lap("numbers");
      let messages: readonly Message[] = event.messages;
      // After a compaction marker, OpenCode builds the request only from the marker on.
      // The rows the view keeps below the marker are read back from OpenCode through
      // the module and rebuilt as OpenCode would build them.
      if (rows[0]?.type === "compaction") {
        marker = rows[0].id;
        const below = await keptBelow(event.sessionID, rows[0].id, surface.view_version);
        timing.cached = below.cached;
        if (timing.record) timing.record.below = below.texts;
        messages = [...restoredBelow(below.rows, event.model, conversionFor(epoch)), ...messages];
        rows = [...below.rows, ...rows];
      }
      lap("below");
      if (notesOut) messages = withoutHostNotes(messages);
      event.messages = asRequestMessages(renderWithPlan(messages, rows, surface.plan, await clean(), epoch));
      lap("plan");
    }
    if (!surface.plan && notesOut) event.messages = asRequestMessages(withoutHostNotes(event.messages));
    // A session without a compaction plan leaves out the signed reasoning its signed floor
    // retired (a changed tool set makes the model provider refuse it): the parts the
    // rides-only plan's `drop` names, on this request and every later one.
    const drop = surface.plan ? undefined : surface.ride_plan?.drop;
    if (drop && Object.keys(drop).length > 0) {
      rows ??= await stored();
      event.messages = asRequestMessages(withoutParts(event.messages, rows, drop));
    }
    // The sends the module delivered with a tool result follow that result, on this
    // request and every later one, so the request's bytes never change. They come only
    // from a plan: the compaction plan's tool parts, or the rides-only plan the module
    // answers a session without one.
    const items = surface.plan?.items ?? surface.ride_plan?.items;
    if (carriesRides(items)) {
      rows ??= await stored();
      event.messages = asRequestMessages(withRides(event.messages, rows, items, epoch));
    }
    lap("rides");
    // Plan notes go in last, after the user messages they follow, so nothing above sees
    // them as stored messages.
    const placed = placePlanNotes(event.messages, surface.plan_notes);
    event.messages = asRequestMessages(withoutUnsignedReasoning(placed.messages, event.model?.providerID, event.model?.id));
    timing.missing = placed.missing;
    lap("notes");
    // Every request's output cap (runner contract §9.3.1): the run's, never above the
    // model's own limit, which OpenCode puts here first; the runner's default where
    // OpenCode puts none.
    event.options = withLimits(event.options, surface.limits);
    event.tools = planned;
    lap("tools");
    // Images an earlier last resort replaced go out as their notes again, as they did
    // then: the notes the module keeps for the session, on every full answer.
    if (surface.media_notes && surface.media_notes.length > 0) {
      event.messages = asRequestMessages(withNotes(event.messages as readonly Message[], surface.media_notes, true));
    }
    // The serving model's media limits stand from each full answer to the next.
    rememberMediaLimits(event.sessionID, surface.media_limits);
    const head: Head = { system: event.system, tools: event.tools, digest: surface.tools_digest };
    const media = await checkMedia(event, timing, undefined, head);
    lap("media");
    if (surface.install === true) await confirm(event.sessionID, surface.generation, true);
    const sent: readonly Message[] = event.messages;
    // Why the request went out in full rather than joined: nothing kept to join to, or
    // the module's answer saying what changed since the kept request.
    timing.joined = { not: recorded ? "recorded" : "not" in prepared ? prepared.not : surface.held?.same === false ? surface.held.why : "unanswered" };
    timing.keep = () => keepRendered(event.sessionID, handed, sent, head, surface, marker, epoch, routeOf(event), media);
  }

  // The request built from a short answer: the system text, the tools and the messages
  // sent for the session's last request, as they were, then the appended messages with
  // the numbers counting gave them, which the module found to be the plan's. Nothing is
  // read from OpenCode and no plan is rendered.
  // `surface` is the module's short answer, or for a request that goes out without
  // asking, what the last answer said about the run.
  // `answered` is, for a request that goes out without asking, the sends the module
  // delivered with the tool calls answered since the last request (`answeredRides`), and
  // for a short answer in a session with no compaction plan, the sends riding the appended
  // messages' results the answer lists (`held.rides`).
  async function renderShort(ctx: HostContext, event: SessionContext, handed: readonly Message[],
    surface: Pick<Surface, "turn_notes" | "plan_notes" | "cache" | "limits">,
    answer: { tail: PlanItem[] }, prepared: Prepared, newest: string | undefined, timing: Timing,
    answered?: ReadonlyMap<string, readonly Ride[]>) {
    const began = performance.now();
    const { under, head } = prepared;
    timing.view_version = under.view;
    rememberTurnNotes(event.sessionID, surface.turn_notes);
    rememberCache(event.sessionID, surface.cache);
    // The session's tools are the ones its last request offered (the plan generation is
    // the same), as that request offered them. As on a full render, a tool OpenCode no
    // longer has registered is registered for the next request, and this one is refused.
    const tools = [...(allowed.get(event.sessionID)?.values() ?? [])];
    const offered: SessionContext["tools"] = event.tools ?? {};
    const kept = requestTools(offered, Object.entries(head!.tools as SessionContext["tools"]));
    if (!kept) {
      await ensure(ctx, tools);
      throw failure("thalamus_plan_tools_unregistered");
    }
    let missing: string[] = [];
    const messages = prepared.render(await clean(), appendedFrom(answer.tail, surface.plan_notes, under, event.model, (anchors) => { missing = anchors; }, answered));
    event.system = head!.system as SessionContext["system"];
    event.tools = kept;
    event.messages = asRequestMessages(messages);
    // A note whose message is among those already sent was placed when that one was.
    timing.missing = missing.filter((after) => !prepared.holds(after));
    event.options = withLimits(event.options, surface.limits);
    // The media measure is the kept request's plus that of the messages appended to it.
    const limits = mediaLimits.get(event.sessionID);
    const joined = limits !== undefined && prepared.media?.key === limitsKey(limits)
      ? added(prepared.media, measure(messages.slice(prepared.sentLength), limits))
      : undefined;
    const media = await checkMedia(event, timing, joined, head!);
    stitcher.keep(event.sessionID, under, handed, event.messages, prepared.next, head, keptTurnNotes(event.sessionID), media);
    timing.joined = { tail: prepared.tail, short: true };
    (timing.parts_us ??= {}).short = Math.round((performance.now() - began) * 1000);
  }

  // What the appended messages need beyond their numbers, taken from the module's plan
  // items for them (`Surface.held.tail`): the sends the module delivered with each tool
  // result, which the plan lists on the tool part, found here by the part's number, or
  // which the tool calls' answers listed (`answered`, by call id); and
  // the plan notes that follow a prompt among them. `missing` is told the notes whose
  // message isn't among the appended ones. `under` is what the kept request was rendered
  // under, which the appended messages follow too.
  function appendedFrom(tail: readonly PlanItem[], notes: Surface["plan_notes"], under: RenderedUnder, model: SessionContext["model"],
    missing?: (anchors: string[]) => void, answered?: ReadonlyMap<string, readonly Ride[]>): Appended {
    const epoch = under.epoch;
    return {
      finish(appended, calls) {
        // The kept request's own messages passed through here when they were first sent.
        const shown = leavesOutHostNotes(under.numbered, epoch) ? withoutHostNotes(appended) : appended;
        const messages = withoutUnsignedReasoning(shown, model?.providerID, model?.id);
        const byNumber = new Map<number, Ride[]>();
        for (const item of tail) {
          if (item.item !== "entry") continue;
          for (const part of item.parts) {
            const listed = (Array.isArray(part.rides) ? part.rides : []).filter((ride) => typeof ride?.text === "string");
            if (listed.length > 0 && part.tag != null) byNumber.set(part.tag, listed);
          }
        }
        const byCall = new Map<string, Ride[]>();
        for (const [call, number] of calls) {
          const listed = byNumber.get(number);
          if (listed) byCall.set(call, listed);
        }
        // What the tool calls' own answers said rides their results; the module's items
        // say the same of a call they name.
        for (const [call, listed] of answered ?? []) {
          if (!byCall.has(call)) byCall.set(call, [...listed]);
        }
        const placed = placePlanNotes(withRidesByCall(messages, byCall, epoch), notes);
        missing?.(placed.missing);
        return placed.messages;
      },
    };
  }

  // The requests sent for each session, kept so the next one can be joined to them
  // (stitch.ts).
  const stitcher = createStitcher();
  // The provider and model a request goes to, as the stitcher keys kept requests by it.
  const routeOf = (event: SessionContext) => `${event.model?.providerID ?? ""}/${event.model?.id ?? ""}`;
  // The same with the effort. Another effort keeps the kept request, so only the question
  // whether to ask the module compares it.
  const selectionOf = (event: SessionContext) => `${routeOf(event)}@${event.model?.variant ?? "default"}`;

  // Per session, the serving model's media limits from the module's last full answer
  // (media.ts), for the sessions answered most lately. A request of a session with none
  // goes out unchecked; its model provider's refusal is the module's to handle.
  const mediaLimits = new Map<string, MediaLimits>();
  const MEDIA_LIMITS_KEPT = 256;
  const rememberMediaLimits = (session: string, limits: MediaLimits | undefined) => {
    mediaLimits.delete(session);
    if (limits === undefined || limits === null || typeof limits !== "object") return;
    mediaLimits.set(session, limits);
    if (mediaLimits.size > MEDIA_LIMITS_KEPT) mediaLimits.delete(mediaLimits.keys().next().value!);
  };

  // Checks a rendered request against its session's media limits (media.ts) and answers
  // its measure, for the request to be kept with. `joined` is the measure of a request
  // joined from the kept one, when that is known; a request with none is measured whole.
  // A request under every limit asks nothing. One over a stated limit first asks the
  // module once to ride for a new view: a view it applied has the request rendered again
  // in full (thrown as `MEDIA_RERENDER`). Still over, or over only an item's own limit,
  // it asks for the module's last resort and sends each item the module names as its
  // note. A request the last resort can't bring under its limits is refused
  // `media_too_large`, with the first limit it breaks as the detail.
  async function checkMedia(event: SessionContext, timing: Timing, joined: MediaSummary | undefined, head: Head): Promise<MediaSummary | undefined> {
    const limits = mediaLimits.get(event.sessionID);
    if (limits === undefined) return undefined;
    const messages = event.messages as readonly Message[];
    const summary = joined?.key === limitsKey(limits) ? joined : measure(messages, limits);
    const headBytes = limits.request_bytes === undefined ? 0
      : (head.bytes ??= (JSON.stringify(head.system)?.length ?? 0) + (JSON.stringify(head.tools)?.length ?? 0));
    const over = overLimits(limits, summary, headBytes);
    if (over.length === 0 && !summary.item_over) return summary;
    const ask = { ask: "media_over_limit", media_over: over, inventory: inventory(messages), request_bytes: requestBytes(summary, headBytes) };
    // A refusal names the limit the request breaks, when the error contract can say it: a
    // request-wide limit. A request over only an item's own limit is refused with no
    // detail, never one filled in with another limit.
    const refused = (code: string, failed = over[0]?.limit) => (code === "media_too_large"
      ? Object.assign(new Error(failed ?? code), { code, detail: failed })
      : failure(code));
    if (over.length > 0 && !timing.media_rode) {
      timing.media_rode = true;
      const answer = await askMedia(event, ask);
      if (answer.media_outcome === "view") throw failure(MEDIA_RERENDER);
      if (answer.media_outcome === "refused") throw refused(answer.refused);
      // `nothing`: the compaction provider brought no view, and the last resort follows.
    }
    const answer = await askMedia(event, timing.media_rode ? { ...ask, phase: "fallback" } : ask);
    if (answer.media_outcome === "refused") throw refused(answer.refused);
    if (answer.media_outcome !== "replace") throw failure("thalamus_media_unanswered");
    const noted = withNotes(messages, answer.media_replacements);
    // The notes must bring the request under every limit, measured as it goes out; a
    // request still over one is refused with the limit it still breaks, never sent.
    const after = measure(noted, limits);
    const still = overLimits(limits, after, headBytes);
    if (still.length > 0 || after.item_over) throw refused("media_too_large", still[0]?.limit);
    event.messages = asRequestMessages(noted);
    return after;
  }

  // Asks the module about a request's media: a model request's surface call carrying the
  // ask, answered without a render plan.
  async function askMedia(event: SessionContext, ask: Record<string, unknown>): Promise<MediaAnswer> {
    const body: Record<string, unknown> = { session_id: event.sessionID, step: true, at_ms: Date.now(), ...ask };
    if (typeof event.model?.id === "string" && event.model.id) body.model = event.model.id;
    if (typeof event.model?.providerID === "string" && event.model.providerID) body.provider = event.model.providerID;
    const newest = newestId(event.messages);
    if (newest !== undefined) body.newest = newest;
    const answer = await call("/oc2/surface", body as SurfaceBody, STEP_MS);
    const failed = moduleFailure(answer);
    if (failed !== null) throw failure(failed);
    const outcome = (answer as { media_outcome?: unknown } | null | undefined)?.media_outcome;
    if (outcome !== "view" && outcome !== "nothing" && outcome !== "replace" && outcome !== "refused") throw failure("thalamus_media_unanswered");
    return answer as unknown as MediaAnswer;
  }

  // Keep the request a full render sent, under what it was rendered from, so the
  // session's next request can be joined to it. The plan gave numbers through its newest
  // message; when that is the request's newest stored message, the next free number is
  // known. Never throws: a request it can't keep leaves the session with nothing kept,
  // and the next request is rendered in full.
  function keepRendered(sessionID: string, handed: readonly Message[], sent: readonly Message[],
    head: Head, surface: Surface, marker: string | null, epoch: number, route: string, media?: MediaSummary) {
    try {
      const plan = surface.plan;
      const under: RenderedUnder = {
        numbered: plan !== undefined && plan !== null,
        view: Number.isSafeInteger(surface.view_version) ? surface.view_version! : null,
        generation: Number.isSafeInteger(surface.generation) ? surface.generation! : null,
        marker,
        epoch,
        route,
      };
      const newest = handed.findLast((message) => typeof message.id === "string" && message.id !== marker)?.id;
      const next = plan && plan.through === newest ? plan.last_tag + 1 : undefined;
      stitcher.keep(sessionID, under, handed, sent, next, head, keptTurnNotes(sessionID), media);
    } catch {
      stitcher.forget(sessionID);
    }
  }

  // A fork's base, taken once: the system text, tools and messages its every request
  // starts with. They are the head's own objects (stitch.ts keeps them and never changes
  // one), so a fork's request starts with the bytes the head sent.
  // `notes` are the turn notes the head's request went out with, which the auth plugin
  // writes into the request beside the messages.
  // Each fork's base, by fork id. The module doesn't say when a fork ends, so the forks
  // used longest ago are let go from memory; such a fork's base, and every fork's after
  // the server was replaced, is read back from its file (`baseFiles`). A fork asked
  // again whose base is in neither place is refused `fork_base_unavailable`, and its
  // caller prepares a new one.
  const forkBases = new Map<string, ForkBase>();
  const FORK_BASES_KEPT = 64;

  // Take `fork`'s base: the newest model request the head had sent when the fork was
  // prepared, as it went out, with the head's answer to it when that answer was finished
  // by then and asks for no tool. The answer is rendered as the head's own next request
  // carries it (`stitcher.after`), so the fork's request is a prefix of that request and
  // reads the provider cache the head wrote.
  //
  // The module can't see the head's requests, so it says when the fork was prepared
  // (`fork.based_at_ms`), and the plugin, which stamps every request it keeps, picks the
  // newest one sent by then. What the head sent afterwards doesn't move the base. A head
  // whose request of that moment is no longer kept (too many newer ones, a replaced
  // server, too many sessions) or whose stored messages no longer hold what that request
  // carried (an undo, a newer compaction marker) has no base: the fork is refused, never
  // answered from another request.
  async function forkBase(ctx: HostContext, event: SessionContext, fork: ForkStep, run_id?: string, record?: Gathered): Promise<ForkBase> {
    const gone = (why: string) => Object.assign(new Error(`${FORK_BASE_UNAVAILABLE}: ${why}`), { code: FORK_BASE_UNAVAILABLE });
    const preparedAt = fork.based_at_ms;
    const request = typeof preparedAt === "number" ? stitcher.sentBy(fork.head, preparedAt) : undefined;
    // No request of the head is kept at all: the base is rebuilt from its stored rows.
    // A head with kept requests, none of them old enough, has sent more than this
    // plugin keeps since the fork was prepared, and is refused as before.
    if (!request && typeof preparedAt === "number" && !stitcher.keeps(fork.head)) return rebuiltBase(ctx, event, fork, preparedAt, run_id, record);
    if (!request) throw gone("the request the head had sent when the fork was prepared isn't kept");
    const headRows = await ctx.session.context({ sessionID: fork.head });
    if (record) record.rows = headRows;
    const at = request.through === undefined ? -1 : headRows.findIndex((row) => row.id === request.through);
    if (at < 0 || !headRows.some((row) => row.id === fork.at)) throw gone("the head no longer stores the messages the fork was prepared on");
    // The head's answer to that request is the first message it stored afterwards. Rows
    // that are no message (the `idle` row that ends a turn, say) say nothing here.
    const answer = headRows.slice(at + 1).find((row) => row.type === "compaction" || restoreRow(row, event.model, "handed", "2.3.0").length > 0);
    const reply = answer as { type?: string; error?: unknown; time?: { completed?: number }; content?: readonly { type: string }[] } | undefined;
    const completed = reply?.time?.completed;
    const finished = reply?.type === "assistant" && reply.error === undefined
      && completed !== undefined && completed <= preparedAt!
      && !(reply.content ?? []).some((part) => part.type === "tool");
    const prepared = stitcher.after(request, finished ? restoreRow(answer!, event.model, "handed", "2.3.0") : []);
    if ("not" in prepared) throw gone(`the head's answer can't be joined to its request (${prepared.not})`);
    if (!prepared.head) throw gone("the head's request went out without a kept system text and tools");
    const messages = prepared.render(await clean(), appendedFrom([], undefined, request.under, event.model));
    const generation = run_id === undefined ? undefined : request.under.generation ?? undefined;
    return { head: prepared.head, messages, notes: request.beside as readonly unknown[] | undefined, generation };
  }

  // A fork's base for a head this plugin keeps no request of: OpenCode unloaded the
  // head's directory after an idle hour, or the server was replaced, and the head has
  // sent nothing since. The head's own next request would then be rendered in full from
  // its stored rows and the module's plan, and the base is that same render of the rows
  // the head stored when the fork was prepared. A full render and the kept messages are
  // the same bytes (the join's own guard, test/same-bytes.test.ts), so this is the
  // head's last request with its answer, without that request having been kept.
  //
  // The module says what the head's last request was rendered from (`fork_base`): the
  // plan and notes in force, since a view or a plan change handed over while the head is
  // idle waits for the head's next request. It refuses when the head has stored a
  // message since the fork was prepared. A last reply that is not finished, or asks for
  // a tool, is left out, as the kept path leaves it out: the base then ends with the
  // request that reply answered.
  async function rebuiltBase(ctx: HostContext, event: SessionContext, fork: ForkStep, preparedAt: number, run_id?: string, record?: Gathered): Promise<ForkBase> {
    const gone = (why: string) => Object.assign(new Error(`${FORK_BASE_UNAVAILABLE}: ${why}`), { code: FORK_BASE_UNAVAILABLE });
    const body: SurfaceBody = { session_id: event.sessionID, fork_base: true };
    if (run_id !== undefined) body.run_id = run_id;
    if (typeof event.model?.id === "string" && event.model.id) body.model = event.model.id;
    if (typeof event.model?.providerID === "string" && event.model.providerID) body.provider = event.model.providerID;
    const answer = await call("/oc2/surface", body, STEP_MS);
    const failed = moduleFailure(answer);
    if (failed !== null) throw failure(failed);
    const base = answer as Surface | undefined;
    if (base?.managed !== true) throw gone("the module doesn't answer for the fork's head");
    if (typeof base.refused === "string") throw gone(`the head's last request can't be rebuilt (${base.refused})`);
    const headRows = await ctx.session.context({ sessionID: fork.head });
    if (record) record.rows = headRows;
    const at = headRows.findIndex((row) => row.id === fork.at);
    if (at < 0) throw gone("the head no longer stores the message the fork was prepared at");
    // Every row through the named message stays listed, so the plan finds each message
    // it keeps; only the messages built from them leave the unfinished reply out.
    let rows: StoredRow[] = headRows.slice(0, at + 1);
    const last = rows.at(-1) as { type?: string; error?: unknown; time?: { completed?: number }; content?: readonly { type: string }[] } | undefined;
    const completed = last?.time?.completed;
    const unfinished = last?.type === "assistant"
      && !(last.error === undefined && completed !== undefined && completed <= preparedAt
        && !(last.content ?? []).some((part) => part.type === "tool"));
    let messages: readonly Message[] = rebuildFromMarker(unfinished ? rows.slice(0, -1) : rows, event.model);
    const epoch = Number.isSafeInteger(base.render_epoch) ? base.render_epoch! : UNRECORDED_RENDER_EPOCH;
    if (rows[0]?.type === "compaction") {
      const below = await keptBelow(fork.head, rows[0].id, base.view_version);
      if (record) record.below = below.texts;
      messages = [...restoredBelow(below.rows, event.model, conversionFor(epoch)), ...messages];
      rows = [...below.rows, ...rows];
    }
    if (leavesOutHostNotes(Boolean(base.plan), epoch)) messages = withoutHostNotes(messages);
    if (base.plan) messages = renderWithPlan(messages, rows, base.plan, await clean(), epoch);
    else messages = withoutParts(messages, rows, base.ride_plan?.drop);
    const items = base.plan?.items ?? base.ride_plan?.items;
    if (carriesRides(items)) messages = withRides(messages, rows, items, epoch);
    messages = withoutUnsignedReasoning(placePlanNotes(messages, base.plan_notes).messages, event.model?.providerID, event.model?.id);
    const tools = Array.isArray(base.tools) ? base.tools.filter((tool) => typeof tool?.name === "string") : [];
    const head: Head = {
      system: typeof base.system_text === "string" ? [{ type: "text", text: base.system_text }] : [],
      tools: Object.fromEntries(tools.map((tool) => [tool.name, {
        description: typeof tool.description === "string" ? tool.description : "",
        input: structuredClone(inputSchema(tool)),
      }])),
    };
    return { head, messages, notes: base.turn_notes as readonly unknown[] | undefined, generation: base.generation };
  }

  // A fork's model request (llm-runner `fork_answer`), in the head's empty child session:
  // the fork's base (`forkBase`), then the fork's earlier questions and answers and its
  // new question. The base is taken at the fork's first request and kept, so the fork
  // answers from the same request whatever the head does afterwards. `effort` is the
  // question's lowered effort, when the module lowered it (`forkQuestionMessages`).
  async function renderFork(ctx: HostContext, event: SessionContext, fork: ForkStep, surface: Surface, record?: Gathered) {
    let base = forkBases.get(fork.id) ?? baseFiles?.load(fork.id);
    if (!base) {
      // A fork that has asked before and lost its base must not be given another one:
      // its earlier questions were answered from the first.
      if (fork.branch.length > 0) {
        throw Object.assign(new Error(`${FORK_BASE_UNAVAILABLE}: the fork's base is no longer kept`), { code: FORK_BASE_UNAVAILABLE });
      }
      base = await forkBase(ctx, event, fork, surface.run_id, record);
      // Written once the request is on its way: the fork's own request doesn't wait.
      const taken = base;
      setTimeout(() => baseFiles?.save(fork.id, taken, onError), 0);
    }
    // Set last, so the map's order is the order of use.
    forkBases.delete(fork.id);
    forkBases.set(fork.id, base);
    while (forkBases.size > FORK_BASES_KEPT) forkBases.delete(forkBases.keys().next().value!);
    // The auth plugin writes the head's turn notes into the fork's request too, as it
    // did into the head's.
    rememberTurnNotes(event.sessionID, base.notes);
    const based = base.head.tools as SessionContext["tools"];
    const offered: SessionContext["tools"] = event.tools ?? {};
    const tools = requestTools(offered, Object.entries(based));
    if (!tools) throw failure(FORK_BASE_UNAVAILABLE);
    // Select all base tools. Only the module knows which of them the fork may run.
    allowed.set(event.sessionID, new Map(surface.fork_tools ? Object.keys(tools).map((name) => [name, { name }]) : []));
    if (surface.fork_tools && surface.step === 1) {
      const answer = await call("/oc2/surface", {
        session_id: event.sessionID, run_id: surface.run_id, fork_catalog: true, generation: base.generation,
      });
      if (!answer || !("managed" in answer) || answer.managed !== true) throw failure("fork_not_asking");
      if (typeof answer.refused === "string") throw failure(answer.refused);
    }
    const options = withOutputCap(event.options, fork.limits?.max_output_tokens, fork.limits?.output_exact === true);
    event.system = base.head.system as SessionContext["system"];
    const asked = forkQuestionMessages(event.messages, new Set([...fork.branch, fork.question]), fork.question, surface.effort, surface.framing);
    if (!asked) throw failure("thalamus_fork_effort_unplaced");
    const suffix = surface.fork_tools ? forkSuffix(event.messages, fork.question, surface.append) : [];
    event.messages = asRequestMessages([...base.messages, ...forkToolResults([...asked, ...suffix], tools)]);
    event.tools = tools;
    event.options = options;
  }

  // Number the request's messages by counting on (number.ts) and compare with the numbers
  // of `plan`, which a full render takes them from. A joined request takes its numbers
  // from counting, so each full render checks that counting still gives the plan's
  // numbers before a joined request carries them. The comparison covers the request from
  // its compaction marker on, where it holds every stored message in order; the messages
  // a view keeps from below the marker are not consecutive, and are never counted. A
  // message that differs stays in the request for many steps, so a session's difference
  // is reported when it is first seen and again only when it moves to another message.
  const differing = new Map<string, string>();
  function countedNumbers(sessionID: string, messages: readonly Message[], rows: readonly StoredRow[], plan: HostPlan): NumbersCompared | undefined {
    let found: NumbersCompared;
    try {
      found = compareWithPlan(trace(messages, rows), plan, rows[0]?.type === "compaction" ? rows[0].id : null);
    } catch {
      // A request the render itself will refuse as stale; it says why.
      return undefined;
    }
    if (!found.differ) {
      differing.delete(sessionID);
      return found;
    }
    const where = `${found.differ.mid}/${found.differ.part}`;
    if (differing.get(sessionID) === where) return { compared: found.compared };
    differing.set(sessionID, where);
    return found;
  }

  // The rows view `view` keeps below compaction marker `marker`, oldest first, and
  // whether they came from this cache. A view keeps the session's history from its cut,
  // the oldest message it keeps, and the module answers only the rows from that cut up to
  // the marker. A later view that cuts earlier keeps rows an earlier answer left out, so
  // the cache holds one answer per marker and view, and a new view reads again. The
  // module sends each row as the JSON text OpenCode served it, and a row is parsed here
  // from that text, so its objects keep OpenCode's own key order: a message rebuilt from
  // it is the same bytes OpenCode built for that row before the marker. Only the sessions
  // that rendered most lately keep their rows: these can hold large tool outputs, and the
  // plugin lives as long as the shared server. A session dropped here reads its rows again
  // at its next request.
  const kept = new Map<string, { marker: string; view: number | undefined; rows: StoredRow[]; texts: string[] }>();
  const KEPT_BELOW_SESSIONS = 64;
  async function keptBelow(sessionID: string, marker: string, view: number | undefined) {
    const cached = kept.get(sessionID);
    if (cached?.marker === marker && cached.view === view) {
      kept.delete(sessionID);
      kept.set(sessionID, cached);
      return { rows: cached.rows, texts: cached.texts, cached: true };
    }
    const texts = await rowTexts(sessionID, marker);
    let rows: StoredRow[];
    try {
      rows = texts.map((text) => JSON.parse(text) as StoredRow);
    } catch {
      throw failure("thalamus_rows_unavailable");
    }
    kept.delete(sessionID);
    kept.set(sessionID, { marker, view, rows, texts });
    if (kept.size > KEPT_BELOW_SESSIONS) kept.delete(kept.keys().next().value!);
    return { rows, texts, cached: false };
  }

  // The texts of the rows kept below `marker`, read a page at a time: one answer holding a
  // large session's rows could pass what the module's link to OpenCode carries in one
  // message. A page that answers `rows_changed` means the view moved between pages, so the
  // rows are read again from the first.
  async function rowTexts(sessionID: string, marker: string): Promise<string[]> {
    for (let restart = 0; restart < 3; restart++) {
      const texts: string[] = [];
      let set: string | undefined;
      for (;;) {
        const page = set === undefined ? { from: texts.length } : { from: texts.length, set };
        const answer = await call("/oc2/rows", { session_id: sessionID, marker, page });
        if (answer?.refused === "rows_changed") break;
        // The session changed while the module read the rows. Reading them again is harmless.
        if (answer?.reason === "shim_unavailable" && restart < 2) {
          await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
          break;
        }
        const part = answer?.row_texts;
        if (!Array.isArray(part) || !part.every((text) => typeof text === "string")) throw failure("thalamus_rows_unavailable");
        texts.push(...part);
        set = typeof answer.set === "string" ? answer.set : undefined;
        if (answer.next === undefined) return texts;
        // Each page must move on, so a wrong answer can't keep the request waiting.
        if (part.length === 0 || answer.next !== texts.length || set === undefined) throw failure("thalamus_rows_unavailable");
      }
    }
    throw failure("thalamus_rows_unavailable");
  }

  // OpenCode writes a compaction marker only when the module asks it to (the module
  // places one at a view's cut). The module supplies the marker's text and the numbering
  // checkpoint it stores, so no model call is made. A compaction the module didn't ask
  // for (a person's `/compact`) is refused, so OpenCode never summarises a session with
  // its own model.
  async function compaction(event: SessionCompaction) {
    const answer = await call("/oc2/marker", { session_id: event.sessionID });
    if (typeof answer?.summary !== "string" || !answer.checkpoint) throw failure("thalamus_compaction_refused");
    // `keepID` left undefined, not unset: OpenCode's default would keep a text copy of
    // the recent tail beside the summary.
    event.result = { summary: answer.summary, metadata: { keepID: undefined, cortexkit_checkpoint: answer.checkpoint } };
  }

  // Report whether an offered plan change is in effect on this request. The module puts a
  // verified change in effect; an unverified one stays pending, and when it was required
  // the module answers `abort` (its reason, such as `host_relaunch_failed`): the run must
  // stop before any model request.
  async function confirm(sessionID: string, generation: number | undefined, verified: boolean, reason?: string) {
    const body: ConfirmBody = { session_id: sessionID, generation, verified };
    if (reason) body.reason = reason;
    const answer = await call("/oc2/surface/confirm", body);
    // A module that failed to record the confirmation leaves the change unconfirmed, so
    // the request isn't sent as if it were in effect.
    const failed = moduleFailure(answer);
    if (failed !== null) throw failure(failed);
    if ((answer as ConfirmAnswer | undefined)?.abort) throw failure("host_relaunch_failed");
  }

  // No tool runs for a hosted session unless its plan names it, whatever asked for it.
  // For tool-aware forks, `renderFork` selects every offered base tool so the module
  // can give the model a normal result even when it refuses to dispatch the call. A tool
  // a plan change removed during the running run passes to the module, whose refusal
  // names the removal (llm-runner §10.2, mid-run apply).
  function gate(event: ToolCallEvent) {
    const names = allowed.get(event?.sessionID);
    if (names?.has(event?.tool)) return;
    if (removedMidRun.get(event?.sessionID)?.has(event?.tool)) return;
    throw failure("tool_not_selected");
  }

  // OpenCode formats schema failures with the registration name, not the name it offered.
  // Its after hook can correct the heading before OpenCode stores the failure.
  function namePlanTool(event: ToolAfterEvent) {
    if (event.status !== "error") return;
    const names = [...allowed.get(event.sessionID)?.keys() ?? [], ...removedMidRun.get(event.sessionID)?.keys() ?? []];
    const name = names.find((name) => registryKey(name) === event.tool);
    if (name === undefined) return;
    const heading = `Invalid arguments for tool "${event.tool}":\n`;
    const { message } = event.error;
    if (!message.startsWith(heading)) return;
    Object.assign(event.error, { message: `Invalid arguments for tool "${name}":\n${message.slice(heading.length)}` });
  }

  // Every prompt registers the session's plan tools first. Text the person typed into an
  // attached terminal then passes the session's pre-user hooks before OpenCode stores it;
  // the runner's own deliveries passed them when written. The text is stored only as the
  // hooks answered it. Whenever they didn't answer (the module can't be asked, it failed
  // while asking them, its own deadline passed first, or it answered in a shape the
  // plugin can't apply) the plan may require one of them, so the text is refused as a
  // hook planned to refuse would refuse it. The plugin doesn't know which sessions have
  // such hooks, so this holds for every session the module hosts; admitting the prompt
  // just above needs the module anyway.
  async function prompt(ctx: HostContext, event: SessionPrompt) {
    await admit(ctx, event.sessionID);
    const delivery = event?.metadata?.[DELIVERY_KEY] as { mode?: unknown; run_id?: unknown } | undefined;
    if (delivery?.mode !== "steer" && event.delivery !== "steer") clearChosenTier(event.sessionID);
    if (typeof delivery?.run_id === "string") {
      forkRuns.set(event.sessionID, { run_id: delivery.run_id, question: event.messageID });
    } else {
      forkRuns.delete(event.sessionID);
    }
    if (delivery) return;
    const text = event?.prompt?.text;
    if (typeof text !== "string") return;
    let reply: PreUserAnswer | NotHosted | Refused | undefined;
    try {
      reply = await call("/oc2/pre_user",
        { session_id: event.sessionID, blocks: [text], deadline_ms: PRE_USER_DEADLINE_MS },
        PRE_USER_DEADLINE_MS + 1_000);
    } catch (error) {
      onError(error);
      throw failure("pre_user_unavailable");
    }
    if (reply && "managed" in reply && reply.managed === false) return;
    const blocks = reply && "blocks" in reply ? reply.blocks : undefined;
    if (Array.isArray(blocks) && blocks.length === 1 && typeof blocks[0] === "string") {
      event.prompt.text = blocks[0];
      return;
    }
    // A module failure names its reason, which the log keeps; the person sees the hooks
    // were unavailable.
    if (reply && "accepted" in reply && reply.accepted === false) onError(failure(String(reply.reason)));
    throw failure("pre_user_unavailable");
  }

  // Taking over the sessions an instance finds running: a newer version the loader is
  // about to switch to, or this plugin set up again by OpenCode. Each live session's plan
  // tools are registered, so a call already in flight finds its tool, and become the
  // session's allowed set, so the gate lets them through. Everything else is rebuilt the
  // way a first request rebuilds it: with no kept request, a session's next request asks
  // the module and renders in full, which gives the same bytes.
  async function hydrate(ctx: HostContext, sessions: readonly Registered[]) {
    const tools = new Map<string, PlanTool>();
    for (const session of sessions) {
      const names = new Set(session.allowed);
      const own = session.tools.filter((tool) => names.has(tool.name));
      allowed.set(session.session_id, new Map(own.map((tool) => [tool.name, tool])));
      for (const tool of session.tools) tools.set(tool.name, tool);
    }
    if (tools.size > 0) await ensure(ctx, [...tools.values()]);
  }

  // Removes this instance's tool registrations, once a newer instance's are in place.
  // OpenCode applies registrations in the order they were added, and the newer instance
  // registered every tool under the same names, so the server already offers its
  // executables; this only stops the older ones from staying around.
  async function retire() {
    await registering;
    for (const old of [...superseded.splice(0), registration]) {
      try {
        await old?.dispose?.();
      } catch (error) {
        onError(error);
      }
    }
    registration = undefined;
  }

  // The questions this instance is answering in fork sessions (a side question asked
  // against a head's context, `runner::fork`), each with the run and step its model
  // requests and tool calls must name. A newer instance takes them over when the loader
  // switches to it (`adoptForks`). A question already set in the newer instance wins,
  // though none can be before the switch.
  function forks(): [string, { run_id: string; question: string; step?: number }][] {
    return [...forkRuns].map(([session, run]) => [session, { ...run }]);
  }
  function adoptForks(handed: unknown) {
    if (!Array.isArray(handed)) return;
    for (const entry of handed) {
      if (!Array.isArray(entry) || typeof entry[0] !== "string") continue;
      const run = entry[1] as { run_id?: unknown; question?: unknown; step?: unknown } | undefined;
      if (typeof run?.run_id !== "string" || typeof run.question !== "string" || forkRuns.has(entry[0])) continue;
      forkRuns.set(entry[0], {
        run_id: run.run_id, question: run.question, ...(Number.isSafeInteger(run.step) ? { step: run.step as number } : {}),
      });
    }
  }

  return { context, gate, namePlanTool, prompt, ensure, compaction, toolAnswered, promptAdmitted, hydrate, retire, forks, adoptForks };
}

// What a permission prompt is answered with on a hosted session. Nobody watches the
// shared server's own prompt, so a request left waiting there would hold the run with no
// sign of why; the plan already chose the session's tools, so a check that would need a
// person's answer is answered no, and the tool fails with this message, which the model
// and the transcript both show.
export function answerPermission(event: PermissionEvaluation) {
  if (event.effect !== "ask") return;
  event.effect = "deny";
  event.message = `Thalamus answers permission prompts by rule on hosted sessions: `
    + `${event.action} needs approval, which this session's plan doesn't give`;
}

// The plugin for one project folder. Its hooks are registered before anything that can
// fail: if setup threw first, OpenCode would skip the plugin for the folder and send its
// requests unmanaged. When the module can't be reached, every hook refuses instead.
export function setupWith(ctx: HostContext, makeCall: () => ModuleCall) {
  let thalamus: ReturnType<typeof createThalamus> | undefined;
  let broken: Error | undefined;
  const untrusted = createTrustCheck();
  let module: ModuleCall | undefined;
  const changes = createModelChanges(() => module);
  const sends = createSends(untrusted, changes);
  try {
    const call = makeCall();
    module = call;
    const state = stateDirOf(process.env);
    thalamus = createThalamus({
      call,
      ...(untrusted ? { untrusted } : {}),
      changes,
      recorder: createRecorder(state),
      baseFiles: createBaseFiles(state === undefined ? undefined : join(state, "thalamus-fork-bases")),
    });
    // Auth plugins on this server choose accounts through routing, per session.
    installRouting(call);
  } catch (error) {
    broken = failure((error as { code?: string } | null | undefined)?.code ?? "thalamus_unavailable");
  }
  const ready = () => {
    if (broken) throw broken;
    return thalamus!;
  };
  return [
    ctx.session.hook("context", (event) => ready().context(ctx, event)),
    ctx.session.hook("prompt", (event) => ready().prompt(ctx, event)),
    ctx.session.hook("compaction", (event) => ready().compaction(event)),
    ctx.session.hook("http.request", sends.http),
    ctx.session.hook("experimental.ws.handshake", sends.handshake),
    ctx.session.hook("experimental.ws.send", sends.frame),
    ctx.session.hook("retry", sends.retry),
    ctx.tool.hook("execute.before", (event) => ready().gate(event)),
    ctx.tool.hook("execute.after", (event) => thalamus?.namePlanTool(event)),
    // Answered by rule even when the module can't be reached: a prompt would wait unseen.
    ctx.permission.hook("evaluate", (event) => answerPermission(event)),
    // Auxiliary model requests have no plan: a title or summary run would send the
    // session's history under OpenCode's own system text and tools.
    ...(["title", "generate"] as const).map((kind) =>
      ctx.session.hook(kind, () => { throw failure(`thalamus_${kind}_refused`); })),
  ];
}

export default {
  id: "thalamus",
  async setup(ctx: Context) {
    // The server's auth plugins reach the vault through the module's relay, when it runs one.
    // The vault accessor plugin, listed before them, has installed the accessor already;
    // that one is kept.
    installVaultOnce(process.env);
    await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env), fetch, { outboxDir: outboxDirOf(process.env) })));
  },
} satisfies PluginDefinition;

// The version of the loader's interface this entry serves (loader/index.ts). The loader
// switches only to a version that names the one it speaks.
export const LOADER_API = 1;

// What the loader gives a version it loads.
export type VersionHost = {
  // Headers every module request carries: which loader and version sent it.
  headers(): Readonly<Record<string, string>>;
  // A look at every module answer, where the module names the version it wants.
  observe(answer: object): void;
  // The permission action plan tools register under (`ThalamusOptions.toolPermission`).
  toolPermission: string;
};

// This version for one project folder, as the loader runs it: the bodies of the hooks the
// loader registered once, `hydrate` to take over the folder's running sessions before the
// loader switches to it, and `retire` to remove its tool registrations once a newer
// version's are in place. The loader registers the hooks itself, so a version can be
// replaced without OpenCode loading the plugin again.
export function instance(ctx: HostContext, host: VersionHost) {
  installVaultOnce(process.env);
  const call = createClient(linkFromEnv(process.env), fetch, {
    outboxDir: outboxDirOf(process.env), headers: host.headers, observe: host.observe,
  });
  const state = stateDirOf(process.env);
  const untrusted = createTrustCheck();
  const changes = createModelChanges(() => call);
  const sends = createSends(untrusted, changes);
  const thalamus = createThalamus({
    call,
    ...(untrusted ? { untrusted } : {}),
    changes,
    recorder: createRecorder(state),
    baseFiles: createBaseFiles(state === undefined ? undefined : join(state, "thalamus-fork-bases")),
    toolPermission: host.toolPermission,
  });
  installRouting(call);
  let afterHook: Registration | undefined;
  return {
    context: (event: SessionContext) => thalamus.context(ctx, event),
    prompt: (event: Parameters<typeof thalamus.prompt>[1]) => thalamus.prompt(ctx, event),
    compaction: (event: Parameters<typeof thalamus.compaction>[0]) => thalamus.compaction(event),
    // The loader calls the first three by the names they had when they only set the service
    // tier: an older loader in a running server knows no others.
    tierHttp: sends.http, tierHandshake: sends.handshake, tierFrame: sends.frame, stopRetry: sends.retry,
    gate: (event: ToolCallEvent) => thalamus.gate(event),
    async hydrate(sessions: readonly Registered[]) {
      await thalamus.hydrate(ctx, sessions);
      // The version owns this hook so an already-running loader can use it without restarting.
      afterHook ??= await ctx.tool.hook("execute.after", thalamus.namePlanTool);
    },
    async retire() {
      try {
        await afterHook?.dispose();
      } finally {
        await thalamus.retire();
      }
    },
    forks: () => thalamus.forks(),
    adoptForks: (forks: unknown) => thalamus.adoptForks(forks),
  };
}

// Set by this file's last statement. The loader counts a version as loaded only when this
// is present: Pi's module loader can hand back the exports of an entry whose evaluation
// threw part way, and those lack it.
export const complete = "thalamus-opencode2";
