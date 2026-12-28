import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { readTokenFd } from "../launch.ts";
import { encode, failure, MAX_BYTES, within } from "../transport.ts";
import type { CodedError } from "../transport.ts";
import { fileQueue } from "./outbox.ts";
import type { QueuedReport, ReportKey, ReportQueue } from "./outbox.ts";
import type {
  ConfirmAnswer, ConfirmBody, DivergedBody, EventsBody, ForkAnswerBody, ForkBaseAnswer, ForkBaseBody, ForkTakeAnswer, ForkTakeBody, MarkerAnswer, OpenAnswer, OpenBody, PiToolOrder,
  ForkReportBody, ForkStepAnswer, ForkStepBody, ForkToolBody, ToolOutcome,
  OpenState, PreUserAnswer, PreUserBody, RenderFailedAnswer, RenderFailedBody, Reply, RoutingAnswer, RoutingBody, StepAnswer, StepBody, StepRefusedBody,
  StepRenderedBody, SurfaceAnswer, SurfaceBody, ToolCallKey, ToolExecuteBody, ToolReply, WatchBody, WindowState,
} from "../wire.ts";

const OPEN_DEADLINE_MS = 5_000;
const VIEW_ACK_MS = 200;
// An attach waits in the module for the session's lock (up to 10 s) and the store (up to
// 5 s), and a first attach fetches the plan. A shorter deadline here gives up on an
// attach the module then completes. The module stops a Pi that hasn't attached 30 s
// after it started, so a longer one gains nothing.
const ATTACH_DEADLINE_MS = 25_000;
const WATCH_DEADLINE_MS = 27_000;
// How long the extension waits out a module outage: once a request on the holder's link fails
// with a refused connection, a timeout or a 5xx (the holder answers `503 recovering`
// while no module instance is attached, and an instance that hasn't adopted this head
// answers the same), every request waits on that same link until this long after the
// first failure. Within it the outage replaces each route's own deadline; past it a
// request is refused `thalamus_unavailable`. Nothing is rendered without the module in
// the meantime: the step waits like any other route.
export const OUTAGE_MS = 5 * 60_000;
// How much earlier than asked a timer may end, measured on the connector's clock.
const TIMER_SLACK_MS = 5;
// The pause between attempts during an outage: doubling from the first, and never more
// than the last, so a module that is back is found within a couple of seconds.
const RETRY_MS = 100;
const RETRY_MAX_MS = 2_000;

// The variables the holder of a hosted head sets for its Pi (the module's
// `pi_hosted::HOLDER_ENDPOINT_ENV` and `HOLDER_TOKEN_FD_ENV`, and the holder's
// `MANAGED_HEAD_VARIABLE`): the address of the holder's plugin listener, stable for the
// Pi's whole life; the inherited descriptor its bearer token is read from; and the
// head's name, the marker that this Pi is a managed head.
export const HOLDER_ENDPOINT_ENV = "THALAMUS_HOLDER_ENDPOINT";
export const HOLDER_TOKEN_FD_ENV = "THALAMUS_HOLDER_TOKEN_FD";
export const MANAGED_HEAD_ENV = "THALAMUS_MANAGED_HEAD";
// Where the holder link read at load is kept for the life of the process. The token's
// descriptor can be read only once, and an extension loaded again in the same process (a
// reload) must still find it.
const HOLDER_LINK = Symbol.for("thalamus.pi.holder-link.v1");
// The module reads the journal before it answers, and waits up to 10 s for a busy store.
const WROTE_DEADLINE_MS = 15_000;

// The holder's plugin listener and the bearer token every request carries.
export type Credentials = { origin: string; token: string };

// The holder link a Pi under a holder was given: `{link}`, or `{failure}` naming why it
// can't be used. Undefined for a Pi with no holder, which cannot attach.
export type HolderLink = { link: Credentials; failure?: undefined } | { link?: undefined; failure: string } | undefined;

// Takes the holder link once, at extension load, before any tool can run: the address
// from its variable, and the token from the inherited descriptor, which is then closed so
// no process Pi starts later can read it. The descriptor's variable is removed too: a Pi
// started from one of this Pi's tools finds no token and fails closed, rather than
// reading whatever descriptor has that number in it. A link that can't be read is a named
// failure, never a reason to look for the module somewhere else.
export function takeHolderLink(env: NodeJS.ProcessEnv = process.env, {
  readFd = readTokenFd, shared = globalThis as { [HOLDER_LINK]?: Credentials },
}: { readFd?: (fd: number) => unknown; shared?: { [HOLDER_LINK]?: Credentials } } = {}): HolderLink {
  if (shared[HOLDER_LINK]) return { link: shared[HOLDER_LINK]! };
  const endpoint = env[HOLDER_ENDPOINT_ENV];
  const fdText = env[HOLDER_TOKEN_FD_ENV];
  delete env[HOLDER_TOKEN_FD_ENV];
  if (endpoint === undefined) return undefined;
  const match = /^http:\/\/127\.0\.0\.1:([0-9]{1,5})$/.exec(endpoint);
  if (!match || Number(match[1]) < 1 || Number(match[1]) > 65535) return { failure: "invalid_holder_endpoint" };
  // Descriptors 0-2 are Pi's RPC stdio; reading or closing them would take Pi down.
  if (typeof fdText !== "string" || !/^[0-9]{1,9}$/.test(fdText) || Number(fdText) < 3) {
    return { failure: "holder_token_unavailable" };
  }
  let token: unknown;
  try {
    token = readFd(Number(fdText));
  } catch {
    return { failure: "holder_token_unavailable" };
  }
  if (typeof token !== "string" || !/^[0-9a-f]{64}$/.test(token)) return { failure: "holder_token_unavailable" };
  const link = Object.freeze({ origin: new URL(endpoint).origin, token });
  shared[HOLDER_LINK] = link;
  return { link };
}

// A request as it is sent, made once for each logical request: every attempt of it (after
// an outage, after a reopen) sends these very bytes, its request id included.
type Prepared = { text: string; requestId: string };

function prepare(payload: Record<string, unknown>): Prepared {
  const requestId = randomUUID();
  return { text: encode({ ...payload, protocol_version: 4, request_id: requestId }), requestId };
}

// Marks `error` as one of the failures an outage is made of: the
// connection refused or lost, the request timed out, or a 5xx answer. Only a connection
// to a holder waits them out without switching transports.
const OUTAGE = Symbol("thalamus.outage");
function outageFailure<T>(error: T): T {
  if (error !== null && typeof error === "object") Object.defineProperty(error, OUTAGE, { value: true });
  return error;
}
export function isOutage(error: unknown) {
  return error !== null && typeof error === "object" && (error as { [OUTAGE]?: boolean })[OUTAGE] === true;
}

// Distinguish an unreadable reply from a decoded module refusal, even if the refusal
// has the same error code. Only the unreadable reply can hide a dispatched call.
const undecodableReplies = new WeakSet<Error>();
function undecodableReply<T extends Error>(error: T): T {
  undecodableReplies.add(error);
  return error;
}
function decodeReply(text: string) {
  try {
    return JSON.parse(text);
  } catch (error) {
    if (error instanceof SyntaxError) undecodableReply(error);
    throw error;
  }
}
export function toolReplyLost(error: unknown) {
  return isOutage(error) || (error instanceof Error && undecodableReplies.has(error));
}

// Where one answered request's time went, in microseconds: from sending it to the
// response's headers, reading the response's body, and parsing it; `chars` is the
// answer's length as read. `holder` is what the holder process in front of the module
// says the request spent there, receiving its body and waiting for the module's answer
// (its two timing headers); both lie inside `headers_us`. A direct connection has none.
export type Exchange = { headers_us: number; body_us: number; parse_us: number; chars: number; holder?: { body_us: number; forward_us: number } };
// Kept beside each answer, so the answer itself stays exactly what the module sent.
const exchanges = new WeakMap<object, Exchange>();
// The exchange that brought `answer`, when `answer` came from a head route.
export const exchangeOf = (answer: unknown): Exchange | undefined =>
  answer !== null && typeof answer === "object" ? exchanges.get(answer) : undefined;
const microsSince = (began: number) => Math.round((performance.now() - began) * 1000);
// A timing header's value, when the response carries a whole number there.
function headerMicros(response: Response, name: string): number | undefined {
  const value = Number(response.headers?.get?.(name) ?? Number.NaN);
  return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

// One request to a head route. The answer is the module's JSON, checked here only for its
// envelope and, for an open, for the fields the connector needs: it is untyped at this
// boundary, and `HeadConnection` gives each route's answer its declared type, whose
// fields each caller checks before use. `answered` is told when an answer came at all,
// whatever it says.
async function post(credentials: Credentials, request: Prepared,
  { fetchImpl, deadlineMs, answered = () => {}, headers, observe }: {
    fetchImpl: typeof fetch; deadlineMs: number; answered?: () => void;
    headers?: () => Readonly<Record<string, string>>; observe?: (answer: object) => void;
  },
  path = "/pi/open"): Promise<any> {
  const controller = new AbortController();
  const deadline = performance.now() + deadlineMs;
  const timer = setTimeout(() => controller.abort(), deadlineMs);
  try {
    return await within((async () => {
      let response: Response;
      const sent = performance.now();
      try {
        response = await fetchImpl(credentials.origin + path, {
          method: "POST", redirect: "error", signal: controller.signal,
          headers: { ...headers?.(), Authorization: `Bearer ${credentials.token}`, "Content-Type": "application/json", Accept: "application/json" },
          body: request.text,
        });
      } catch (error) {
        throw outageFailure(error);
      }
      if (response.status !== 200) {
        await response.body?.cancel();
        const refused = failure(response.status === 401 ? "head_reopen_required" : "head_open_refused");
        throw response.status >= 500 ? outageFailure(refused) : refused;
      }
      answered();
      const headers_us = microsSince(sent);
      const reading = performance.now();
      const reader = response.body?.getReader();
      if (!reader) throw undecodableReply(failure("invalid_head_reply"));
      const chunks: Uint8Array[] = [];
      let size = 0;
      try {
        while (true) {
          let read: Awaited<ReturnType<typeof reader.read>>;
          try {
            read = await reader.read();
          } catch (error) {
            throw outageFailure(error);
          }
          const { done, value } = read;
          if (done) break;
          size += value.byteLength;
          if (size > MAX_BYTES) throw undecodableReply(failure("invalid_head_reply"));
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      const text = Buffer.concat(chunks).toString("utf8");
      const body_us = microsSince(reading);
      const parsing = performance.now();
      const reply = decodeReply(text);
      if (reply !== null && typeof reply === "object") {
        observe?.(reply);
        const exchange: Exchange = { headers_us, body_us, parse_us: microsSince(parsing), chars: text.length };
        const [held, forwarded] = [headerMicros(response, "x-thalamus-holder-body-us"), headerMicros(response, "x-thalamus-holder-forward-us")];
        if (held !== undefined && forwarded !== undefined) exchange.holder = { body_us: held, forward_us: forwarded };
        exchanges.set(reply, exchange);
      }
      if (reply?.protocol_version !== 4 || reply.request_id !== request.requestId) throw undecodableReply(failure("invalid_head_reply"));
      if (reply.accepted === false) {
        const coded = /^[a-z][a-z0-9_]{0,63}$/.test(reply.reason ?? "");
        // A tool call can be refused with a sentence instead of a code: a call to a tool
        // a pending plan change removes is refused with the runner contract's removal
        // sentence. Pi writes the error's message as the call's result, so the model
        // reads that sentence, as it does on OpenCode 2.
        const sentence = !coded && path === "/pi/tools/execute" && typeof reply.reason === "string"
          && reply.reason.length > 0 && reply.reason.length <= 1024 ? reply.reason : undefined;
        const error: CodedError & { field?: string } = failure(coded ? reply.reason : sentence !== undefined ? "tool_refused" : "invalid_head_reply");
        if (sentence !== undefined) error.message = sentence;
        if (reply.detail?.field === "plan.compaction_item") error.field = "plan.compaction_item";
        // Pi writes this message as the submit's tool result. Keep the refusal code
        // for the connector, but tell the model what to fix on its next attempt.
        if (path === "/pi/tools/execute" && error.code === "invalid_submit"
          && Array.isArray(reply.errors) && reply.errors.length > 0 && reply.errors.every((item: unknown) => typeof item === "string")) {
          const suffix = reply.errors_truncated === true ? "\n[errors truncated]" : "";
          error.message = `${error.code}: ${reply.errors.join("\n")}${suffix}`;
        }
        throw error;
      }
      if (path === "/pi/open" && (typeof reply.lineage !== "string" || !reply.lineage
          || !Number.isSafeInteger(reply.first_ordinal) || reply.first_ordinal < 0
          || !/^[a-f0-9]{64}$/.test(reply.session_token ?? ""))) throw failure("invalid_head_reply");
      return reply;
    })(), deadline);
  } catch (error) {
    // The request's own deadline passed: a timeout, which an outage is made of too.
    const timedOut = (error as { code?: unknown } | null | undefined)?.code === "deadline"
      || performance.now() >= deadline || controller.signal.aborted;
    throw timedOut ? outageFailure(error) : error;
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}

export type ConnectorOptions = {
  // The holder's link, for a Pi under a holder: every request, the open included, goes
  // there with the holder's token, and an outage is waited out on it.
  link: Credentials;
  fetchImpl?: typeof fetch;
  // Each request's deadline, the attach included unless `attachDeadlineMs` is given.
  deadlineMs?: number;
  outageMs?: number;
  retryMs?: number;
  now?: () => number;
  sleep?: (ms: number) => Promise<unknown>;
  // Where a Pi under a holder keeps each session's report queue (head/outbox.ts). Given,
  // the open tells the module the extension keeps one, and its step refusals and render
  // reports go through the queue; without it they are sent as before.
  outboxDir?: string;
  // The attach's own deadline for each attempt; without it, `deadlineMs` when given, else
  // ATTACH_DEADLINE_MS.
  attachDeadlineMs?: number;
  // Under the loader (loader/index.ts): headers every request carries, saying which loader
  // and version sent it, and a look at every answer, where the module names the version it
  // wants. Neither can change the request's credential.
  headers?: () => Readonly<Record<string, string>>;
  observe?: (answer: object) => void;
};

// One session's connection to the module, as the connector answers it.
export type HeadConnection = {
  open(payload: OpenBody): Promise<OpenState>;
  setToolOrder(order: PiToolOrder): void;
  toolGeneration(): number | undefined;
  watch(payload: WatchBody): Promise<WindowState>;
  ride(payload: Record<string, unknown>): Promise<unknown>;
  hold(payload: Record<string, unknown>): Promise<unknown>;
  events(payload: EventsBody): Promise<Reply>;
  restart?(payload: { trigger: string }): Promise<{ accepted?: boolean }>;
  preUser(payload: PreUserBody, deadline?: number): Promise<PreUserAnswer>;
  surface(payload: SurfaceBody): Promise<SurfaceAnswer>;
  confirmSurface(payload: ConfirmBody): Promise<ConfirmAnswer>;
  surfaceDiverged(payload: DivergedBody): Promise<unknown>;
  tool(payload: ToolExecuteBody, deadline?: number): Promise<ToolReply>;
  waitTool(payload: ToolCallKey, deadline?: number): Promise<ToolReply>;
  cancelTool(payload: ToolCallKey): Promise<ToolReply>;
  routing(payload: RoutingBody, deadline?: number): Promise<RoutingAnswer>;
  forkTake(payload: ForkTakeBody): Promise<ForkTakeAnswer>;
  forkBase(payload: ForkBaseBody): Promise<ForkBaseAnswer>;
  forkAnswer(payload: ForkAnswerBody): Promise<unknown>;
  forkStep(payload: ForkStepBody): Promise<ForkStepAnswer>;
  forkReport(payload: ForkReportBody): Promise<{ accepted?: boolean }>;
  forkTool(payload: ForkToolBody, deadline: number): Promise<ToolOutcome>;
  step(payload: StepBody, deadline?: number): Promise<StepAnswer>;
  stepRefused(payload: StepRefusedBody): Promise<unknown>;
  stepFailed?(payload: { error: string }, deadline: number): Promise<{ retry?: unknown }>;
  renderFailed(payload: RenderFailedBody): Promise<RenderFailedAnswer>;
  stepRendered(payload: StepRenderedBody): Promise<unknown>;
  ackView?(version: number): Promise<{ view_recorded?: boolean }>;
  marker(payload: Record<string, never>): Promise<MarkerAnswer>;
  reopen(): Promise<OpenState>;
  // Whether the module's latest open answer declared block order (`block_order`): only
  // then does the live stream announce reply blocks.
  blockOrder?(): boolean;
  // Settles at once while the module answers; during an outage, once it answers again,
  // or rejects `thalamus_unavailable` at the outage's deadline. A model request checks
  // it before it waits on anything else (head/step.ts).
  available(): Promise<void>;
  // Whether an outage is in progress: a request has failed and none has been answered
  // since.
  inOutage(): boolean;
  // Counts ended outages and measures time since the last one ended on this
  // connection's clock, so a step can restart its answer window after recovery.
  outageRecovery(): { count: number; elapsedMs: number };
  // How long this connection has spent in outages, the current one included: a tool
  // call's own reply limit doesn't count that time (head/tools.ts).
  outageMs(): number;
  // Tells the module Pi wrote entries to the session's journal.
  wrote(): Promise<unknown>;
  close(): void;
};

// How a route's request is retried when it meets an outage on a holder's link: `wait`
// sends the same bytes again until the module answers or the outage's deadline passes;
// `once` never sends it again (an execute with no durable key, which the module could
// run twice); `queue` keeps it and sends it once the module answers again (a cancel).
type Retry = "wait" | "once" | "queue";

// Connector interface: open(payload) -> the initial runner state; close() withdraws
// the connection. Credentials never leave this implementation. A connector is for
// one session only, with no arbitrary-route or caller-supplied-token escape hatch.
export function createHeadConnector({
  link, fetchImpl = fetch, deadlineMs: routeDeadlineMs, attachDeadlineMs,
  outageMs = OUTAGE_MS, retryMs = RETRY_MS, now = () => performance.now(),
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)), outboxDir, headers, observe,
}: ConnectorOptions): HeadConnection {
  const deadlineMs = routeDeadlineMs ?? OPEN_DEADLINE_MS;
  const attachDeadline = attachDeadlineMs ?? routeDeadlineMs ?? ATTACH_DEADLINE_MS;
  let session: string | undefined;
  let opening: Promise<OpenState> | undefined;
  let metadata: Record<string, unknown> | undefined;
  let toolOrder: PiToolOrder | undefined;
  let credentials: Credentials | undefined;
  // How many times the session was opened again after a refused credential.
  let attaches = 0;
  let closed = false;
  // The outage in progress: when its first failure was seen.
  let outage: { since: number } | null = null;
  let pastOutages = 0;
  let recoveries = 0;
  let recoveredAt = 0;
  const waiting: { resolve: () => void; reject: (error: unknown) => void }[] = [];
  // Cancels sent during an outage, to send once the module answers again.
  const cancels: { path: string; request: Prepared }[] = [];
  const outageDeadline = () => outage!.since + outageMs;
  // The session's report queue, once it is open, for a Pi under a holder given a place
  // for it. Its whole content is sent (`drain`) before any other request after each
  // attach and after each outage, and again after each report is kept.
  let queue: ReportQueue | undefined;
  let needsDrain = true;
  let draining: Promise<void> | undefined;
  // A report kept while the queue was being sent: it goes with another send right after.
  let drainAgain = false;
  let drainRetry: ReturnType<typeof setTimeout> | undefined;
  let drainPause = retryMs;
  // What the module's last answers named: the store they came from, and the run of the
  // last step with how many of its steps were answered. A report is keyed by these.
  let storeEpoch: string | undefined;
  let blockOrder = false;
  // For a Pi started by session.send, the tool-order report proves which open
  // installed the tools. The holder's transport credential stays separate.
  let watchSessionToken: string | undefined;
  let run = { id: "", steps: 0 };
  // Whether the step asked last was answered, and the renders reported since.
  let stepAnswered = false;
  let renders = 0;
  function answered() {
    if (!outage) return;
    pastOutages += now() - outage.since;
    outage = null;
    recoveries += 1;
    recoveredAt = now();
    for (const waiter of waiting.splice(0)) waiter.resolve();
    for (const queued of cancels.splice(0)) {
      void send(queued.path, queued.request, deadlineMs, "queue").catch(() => {});
    }
  }
  function failed() {
    if (!outage) {
      outage = { since: now() };
      // The module may be another instance once it answers again: it hears the queue
      // before anything else.
      needsDrain = true;
    }
  }
  // One request, attempted as `retry` says on an outage. During an outage an attempt
  // waits at most what is left of it; past its deadline every request still makes one
  // attempt, which is how the module's return is found. With `budget` (a time on this
  // connector's clock) nothing waits past it, the outage's retries included, and no
  // attempt starts after it: the caller has stopped waiting for the answer by then.
  async function send(path: string, request: Prepared, deadline: number, retry: Retry = "wait", budget?: number): Promise<any> {
    // A healthy outbox or another answered route does not renew this logical
    // request's budget. Link outage accounting still serves availability and tools.
    let failedAt: number | undefined;
    // A direct step report describes a request already finished or given up. Without
    // a durable queue, it shares the link's remaining budget rather than holding the
    // turn for another outage bound; past that bound it still makes one attempt.
    const report = path === "/pi/step/refused" || path === "/pi/step/rendered";
    const requestDeadline = () => (report ? outage!.since : failedAt!) + outageMs;
    let tried = false;
    for (let pause = retryMs; ; pause = Math.min(pause * 2, RETRY_MAX_MS)) {
      if (closed) throw failure("closed");
      // After an attach or an outage, the session's report queue reaches the module
      // before any other request, a request sent again included.
      if (queue && needsDrain && path !== "/pi/outbox" && path !== "/pi/open") {
        const began = now();
        let unsent = false;
        const sent = drain().catch(() => { unsent = true; });
        const until = failedAt === undefined ? Infinity : failedAt + outageMs;
        // The queue waits out an outage of its own, which can have begun later than this
        // request's. Past this request's bound it goes on without the queue.
        if (until < (budget ?? Infinity)) await within(sent, until);
        else await before(sent, budget);
        // A queue that couldn't be sent has already waited for the module, for this request
        // as well.
        if (unsent) failedAt ??= began;
      }
      const since = report ? outage?.since : failedAt;
      const left = Math.min(since === undefined ? Infinity : requestDeadline() - now(), budget === undefined ? Infinity : budget - now());
      if (budget !== undefined && left <= 0) throw failure("deadline");
      // A request that was sent before looks only once more past the bound, briefly. A timer
      // can end a moment early, and a try with only that moment left couldn't be answered.
      const slack = budget === undefined ? TIMER_SLACK_MS : 0;
      const wait = Math.min(deadline, left > slack ? left : tried ? RETRY_MAX_MS : deadline);
      tried = true;
      try {
        return await post(credentials!, request, { fetchImpl, deadlineMs: wait, answered, headers, observe }, path);
      } catch (error) {
        if (!isOutage(error)) throw error;
        failedAt ??= now();
        failed();
        if (retry === "queue") {
          cancels.push({ path, request });
          return { accepted: true, queued: true };
        }
        if (retry === "once") throw error;
        if (now() >= requestDeadline()) throw outageFailure(failure("thalamus_unavailable"));
        if (budget !== undefined && now() >= budget) throw failure("deadline");
        await sleep(Math.min(pause, Math.max(0, requestDeadline() - now()), budget === undefined ? Infinity : budget - now()));
      }
    }
  }
  // Whether `pending` (which must not reject) ended before `until`, a time on this
  // connector's clock. The bound is a real timer, so a send that is quick to answer is never
  // cut short by a test's stand-in clock.
  async function within(pending: Promise<unknown>, until: number): Promise<boolean> {
    const left = until - now();
    if (left <= 0) return false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([pending.then(() => true),
        new Promise<boolean>((resolve) => { timer = setTimeout(() => resolve(false), left); })]);
    } finally {
      clearTimeout(timer);
    }
  }
  // Waits for `pending` (which must not reject), but with `budget` no longer than that:
  // a request bounded by its caller's deadline doesn't wait out an open or a queue send
  // that the outage holds.
  async function before(pending: Promise<unknown>, budget: number | undefined): Promise<void> {
    if (budget === undefined) await pending;
    else if (!await within(pending, budget)) throw failure("deadline");
  }
  async function attach(): Promise<OpenState> {
    if (!link) throw failure("holder_link_unavailable");
    if (closed) throw failure("closed");
    const previous = credentials;
    credentials = link;
    let reply: OpenAnswer;
    try {
      reply = await send("/pi/open", prepare({ ...metadata!,
        ...(queue ? { outbox: 1 } : {}), ...(toolOrder ? { tool_order: toolOrder } : {}) }), attachDeadline);
    } catch (error) {
      credentials = previous;
      throw error;
    }
    if (closed) throw failure("closed");
    const { session_token, watch_session_token, ...state } = reply;
    watchSessionToken = watch_session_token === true ? session_token : undefined;
    if (typeof state.store_epoch === "string") storeEpoch = state.store_epoch;
    blockOrder = state.block_order === true;
    needsDrain = true;
    // The holder checks its token; the module never sees it.
    credentials = link;
    return state;
  }
  async function route(name: string, payload: object, deadline = deadlineMs, retry: Retry = "wait") {
    return routePath(`/bridge/v4/shim/${name}`, payload, deadline, retry);
  }
  async function routePath(path: string, payload: object, deadline = deadlineMs, retry: Retry = "wait", budget?: number) {
    if (closed) throw failure("closed");
    if (!opening) throw failure("head_not_open");
    const snapshot = JSON.parse(encode(payload));
    if (snapshot.session_id !== undefined && snapshot.session_id !== session) throw failure("head_session_mismatch");
    snapshot.session_id = session;
    const request = prepare(snapshot);
    // Through a holder the credential never changes, so a failed reopen doesn't stop a
    // route: it is sent, and a module that doesn't know the session asks for an open.
    await before(opening.catch(() => {}), budget);
    const seen = attaches;
    try {
      return await send(path, request, deadline, retry, budget);
    } catch (error) {
      if ((error as { code?: string } | null | undefined)?.code !== "head_reopen_required") throw error;
      // A new module instance behind a holder knows the session only once it is opened
      // again. Concurrent route failures share one open instead of fetching the plan repeatedly.
      if (attaches === seen) {
        attaches += 1;
        opening = attach();
      }
      const reopened = opening;
      let refused: unknown;
      await before(reopened.then(() => {}, (error) => { refused = error ?? failure("head_open_refused"); }), budget);
      if (refused !== undefined) throw refused;
      if (closed) throw failure("closed");
      return send(path, request, deadline, retry, budget);
    }
  }
  // Sends the session's whole report queue and drops what the module acknowledged. One
  // at a time; a report kept meanwhile goes with another send right after.
  function drain(): Promise<void> {
    if (!queue || closed) return Promise.resolve();
    if (draining) {
      drainAgain = true;
      return draining;
    }
    clearTimeout(drainRetry);
    drainRetry = undefined;
    // Sends the queue again later, also if Pi is idle until then.
    const later = () => {
      if (closed || drainRetry) return;
      drainRetry = setTimeout(() => void drain().catch(() => {}), drainPause);
      drainRetry.unref();
      drainPause = Math.min(drainPause * 2, RETRY_MAX_MS);
    };
    draining = (async () => {
      // `draining` holds this promise before the queue is read, so that a failed read clears it.
      await undefined;
      try {
        const entries = queue!.entries();
        const reply = await send("/pi/outbox", prepare({ session_id: session, entries }), deadlineMs);
        queue!.settle(entries, reply?.acks);
        needsDrain = false;
        // A transport answer doesn't mean the module could persist the report.
        if (Array.isArray(reply?.acks) && reply.acks.some((ack: { refused?: string } | null) => ack?.refused === "shim_unavailable")) later();
        else drainPause = retryMs;
      } catch (error) {
        later();
        throw error;
      } finally {
        draining = undefined;
        if (drainAgain) {
          drainAgain = false;
          if (!drainRetry) void drain().catch(() => {});
        }
      }
    })();
    return draining;
  }
  // Keeps a report in the queue, keyed by the run and step it is about, and sends the
  // queue. A refusal of a step the module answered names that step; one of a step it
  // never answered names no run, and the module takes it as the run in progress when it
  // was made. Nothing waits for the module.
  function report(kind: QueuedReport["kind"], payload: object) {
    const made = Date.now();
    let key: ReportKey;
    if (kind === "rendered") key = { run_id: run.id, step: run.steps, attempt: renders++ };
    else if (stepAnswered) key = { run_id: run.id, step: run.steps, attempt: 0 };
    else key = { run_id: "", step: made, attempt: 0 };
    if (kind === "refused") {
      try {
        key.attempt = queue!.refusals(key);
      } catch {
        // How many there are can't be read now. The time keeps this one's key its own.
        key.attempt = made;
      }
    }
    queue!.add({ ...JSON.parse(encode(payload)), kind, key, store_epoch: storeEpoch, made_at_ms: made });
    if (!drainRetry) void drain().catch(() => {});
    return Promise.resolve({ accepted: true, queued: true });
  }
  function noteStep(answer: StepAnswer) {
    if (typeof answer?.store_epoch === "string") storeEpoch = answer.store_epoch;
    const id = answer?.report?.run_id;
    if (typeof id !== "string") return;
    if (id !== run.id) run = { id, steps: 0 };
    run.steps += 1;
    renders = 0;
    stepAnswered = true;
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
      if (outboxDir && !queue) queue = fileQueue(join(outboxDir, `${encodeURIComponent(session)}.jsonl`));
      opening ??= attach();
      return opening;
    },
    setToolOrder(order) { toolOrder = order; },
    blockOrder: () => blockOrder,
    toolGeneration: () => toolOrder?.generation,
    // The module holds an unchanged watch for up to 25 s before answering.
    // The first poll after a cold attach carries the order of the tools installed from
    // the open answer. Later polls can also report the order after restoring a surface.
    watch: (payload) => route("watch", toolOrder ? { ...payload, tool_order: toolOrder,
      ...(watchSessionToken ? { session_token: watchSessionToken } : {}) } : payload, WATCH_DEADLINE_MS),
    ride: (payload) => route("ride", payload),
    hold: (payload) => route("hold", payload),
    events: (payload) => route("events", payload),
    // A message the person typed, through the session's pre-user hooks.
    preUser: (payload, deadline) => route("pre_user", payload, deadline),
    // At a run's start, the tools and system text that run must use, and whether an
    // installed change was read back.
    surface: (payload) => routePath("/pi/surface", payload),
    restart: (payload) => routePath("/pi/restart", payload, deadlineMs, "once"),
    confirmSurface: (payload) => routePath("/pi/surface/confirm", payload),
    surfaceDiverged: (payload) => routePath("/pi/surface/diverged", payload),
    // Runs one plan tool call in the module. A call may take as long as its tool's own
    // reply limit, so the caller passes the deadline. Only a call with its durable key is
    // sent again after an outage: the module answers it from its record of that key. One
    // without a key could run twice, so it fails instead.
    tool: (payload, deadline) => routePath("/pi/tools/execute", payload, deadline,
      typeof payload?.call_key === "string" ? "wait" : "once"),
    // Asks again for a call the module still runs (`pending`).
    waitTool: (payload, deadline) => routePath("/pi/tools/wait", payload, deadline),
    // A cancel the module can't be told now is kept and sent once it answers again.
    cancelTool: (payload) => routePath("/pi/tools/cancel", payload, deadlineMs, "queue"),
    // An auth plugin's account request or outcome report, relayed to routing under the
    // head's session scope. An account request passes its caller's deadline, which then
    // bounds the whole request, an outage's retries and a reopen included: the provider
    // request waits behind it. A report passes none and waits out an outage as most
    // routes do.
    routing: (payload, deadline) => routePath("/pi/routing", payload, deadline, "wait",
      deadline === undefined ? undefined : now() + deadline),
    // A fork's question, taken when the module asks for it through Pi (head/forks.ts),
    // and its answer. Neither is sent again after an outage: the module stops waiting for
    // an attempt whose answer doesn't come, and a new attempt is a new question.
    forkTake: (payload) => routePath("/pi/fork/take", payload, deadlineMs, "once"),
    forkBase: (payload) => routePath("/pi/fork/take", { ...payload, fork_base: true }, deadlineMs, "once"),
    forkAnswer: (payload) => routePath("/pi/fork/answer", payload, deadlineMs, "once"),
    forkStep: (payload) => routePath("/pi/fork/step", payload, deadlineMs, "once"),
    forkReport: (payload) => routePath("/pi/fork/report", payload, deadlineMs, "once"),
    forkTool: (payload, deadline) => routePath("/pi/fork/tool", payload, deadline, "once"),
    // Before a model request: the session's compaction runs and the module answers the
    // request's render plan, or a refusal, or nothing for a session that doesn't compact.
    // The module may wait on its provider first, so the caller passes the deadline.
    step(payload, deadline) {
      // A media ask (head/media.ts) is a second exchange about the request the last step
      // answered: it leaves that step's run key in place, so a refusal that follows still
      // names the run whose request it refuses.
      if ((payload as { ask?: unknown }).ask !== undefined) return routePath("/pi/step", payload, deadline);
      stepAnswered = false;
      return routePath("/pi/step", payload, deadline).then((answer: StepAnswer) => {
        noteStep(answer);
        return answer;
      });
    },
    // A model request the extension refused; the run ends with the reason. Without a
    // report queue it goes at once, naming the run whose step was answered last, when one
    // was.
    stepRefused: (payload) => queue ? report("refused", payload)
      : routePath("/pi/step/refused", stepAnswered && run.id ? { ...payload, run_id: run.id } : payload),
    // The first request of a newly picked model failed: whether the turn has its earlier
    // model again.
    stepFailed: (payload, deadline) => routePath("/pi/step/failed", payload, deadline, "once"),
    // Asked while a model request waits, once: a module that can't answer leaves the
    // request refused as it would have been.
    renderFailed: (payload) => routePath("/pi/step/render_failed", payload, deadlineMs, "once"),
    // How long a model request's render took, for the module's log.
    stepRendered: (payload) => queue ? report("rendered", payload) : routePath("/pi/step/rendered", payload),
    ackView: (version) => routePath("/pi/step/rendered", { ack_view: true, view_version: version },
      VIEW_ACK_MS, "once", now() + VIEW_ACK_MS),
    // The text, checkpoint and cut of the compaction marker the module asked Pi to write.
    marker: (payload) => routePath("/pi/marker", payload),
    // A fresh open of the same session. The module keeps the session credential,
    // and the reply is its current state, as a probe after an outage needs.
    async reopen() {
      if (closed) throw failure("closed");
      if (!opening) throw failure("head_not_open");
      await opening.catch(() => {});
      attaches += 1;
      opening = attach();
      return opening;
    },
    available() {
      if (closed) return Promise.reject(failure("closed"));
      if (!outage) return Promise.resolve();
      const left = outageDeadline() - now();
      if (left <= 0) return Promise.reject(failure("thalamus_unavailable"));
      return new Promise<void>((resolve, reject) => {
        const waiter = { resolve, reject };
        waiting.push(waiter);
        void sleep(left).then(() => {
          const at = waiting.indexOf(waiter);
          if (at === -1) return;
          waiting.splice(at, 1);
          reject(failure("thalamus_unavailable"));
        });
      });
    },
    outageMs: () => pastOutages + (outage ? now() - outage.since : 0),
    inOutage: () => outage !== null,
    outageRecovery: () => ({ count: recoveries, elapsedMs: now() - recoveredAt }),
    close() {
      closed = true;
      clearTimeout(drainRetry);
      for (const waiter of waiting.splice(0)) waiter.reject(failure("closed"));
    },
    // Pi wrote entries to the session's journal: the module reads them from the file.
    // The request names no entry.
    wrote: () => routePath("/pi/wrote", {}, WROTE_DEADLINE_MS),
  };
}
