// An auth plugin looks up `globalThis[Symbol.for("cortexkit.routing")]` when it chooses an
// account for a request. Every session on this server is hosted by the module, so the
// accessor relays the plugin's request to the module, which asks routing for the
// session's active run. Any failure answers `null`, and the plugin keeps its own choice.
// A plugin that asks with `refusals: true` is also told when routing refused the request
// an account, as `{refused: {...}}`, and then sends nothing; a router that couldn't be
// asked still answers `null`, unless the plugin also asked with `waits_for_selection`
// (see `AccountRequest`).
// The same handle lists the session's turn notes (`turn_notes()`), which the Anthropic
// auth plugin places in the request it writes, and takes its reports about them. It also
// answers the session's cache policy (`cache()`) and whether a plan tool call is running
// (`tool_wait()`), which the auth plugins read to choose a cache lifetime and to keep the
// cache warm, and takes their cache reports (`cache_touch`, `cache_warm_stopped`).
// `account_choice()` names the model, effort and speed of the session's newest request, so
// that a plugin that keeps one account for a whole turn asks again only when they change.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request. It
// may also pass `signal`: once that aborts, the ask answers `null` at once, and a choice
// the module answers after the abort, or in the same moment, goes unused.
import type { CachePolicy, ModuleCall, RoutingBody, RoutingChoice, TurnNote } from "./wire.ts";
import { hasTiers, rememberChosenTier } from "./service-tier.ts";

export const MAX_DEADLINE_MS = 2000;

// The reports on their way to the module, per session. The module hears of a failed request from
// OpenCode, by another way, and a report about the same request can say what the failure means:
// that the plan's limit is used up, and until when. So OpenCode's failure waits for the reports
// that were made before it (sends.ts), but never for longer than this.
const REPORT_WAIT_MS = 1000;
const underWay = new Map<string, Set<Promise<unknown>>>();

function onItsWay<T>(sessionId: string, report: Promise<T>): Promise<T> {
  const reports = underWay.get(sessionId) ?? new Set();
  underWay.set(sessionId, reports.add(report));
  const over = () => {
    reports.delete(report);
    if (reports.size === 0 && underWay.get(sessionId) === reports) underWay.delete(sessionId);
  };
  report.then(over, over);
  return report;
}

export async function reportsTaken(sessionId: string): Promise<void> {
  const reports = underWay.get(sessionId);
  if (!reports) return;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<void>((resolve) => { timer = setTimeout(resolve, REPORT_WAIT_MS); });
  await Promise.race([Promise.allSettled([...reports]), late]);
  clearTimeout(timer);
}

const ROUTING = "/oc2/routing";

// What an auth plugin passes when it asks for an account: the provider and model the
// request goes to, and how long it can wait out a held account.
// The warm credential avoids an account switch that would rewrite the conversation's prompt cache.
// It is spelled `warm_credential`, as common-auth's routing helper puts it on the request.
// A plugin that waits out a full routing capacity cap itself marks its asks
// `waits_for_capacity: true`, as common-auth's `askRoutingUntilCapacity` does, and asks
// again at the time the refusal names; each ask reaches routing as a new question. Only
// such an ask is told `concurrency_full`; any other gets the final refusal, so a plugin
// that would read an unknown code as silence never sends past the cap.
// A plugin that also waits when routing doesn't answer marks its asks
// `waits_for_selection: true`: on a run that holds no account yet it is then told
// `account_selection_refused` (routing code `account_selection_unavailable`) with
// `retry_after_secs`, and asks again after that long, instead of getting `null` and
// sending on a login of its own.
export type AccountRequest = { provider?: string; modelId?: string; hold_wait_max_s?: number; warm_credential?: string; candidates?: unknown; refusals?: boolean; waits_for_capacity?: boolean; waits_for_selection?: boolean; mode?: string; step?: string; request_id?: string; after?: string; exhausted?: unknown; paid_credits?: true; account_continue_billing?: true };

function requestId(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && Buffer.byteLength(value) <= 256;
}

function reportFields(report: unknown): unknown {
  if (!report || typeof report !== "object" || Array.isArray(report)) return report;
  if (!("request_id" in report || "started_at_ms" in report || "observed_at_ms" in report || "paid_credits" in report)) return report;
  const fields: Record<string, unknown> = { ...report };
  if (fields.paid_credits !== true) delete fields.paid_credits;
  if (!requestId(fields.request_id)) delete fields.request_id;
  for (const key of ["started_at_ms", "observed_at_ms"]) {
    const value = fields[key];
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) delete fields[key];
  }
  return fields;
}
// The handle the routing accessor answers for one session.
export type RoutingHandle = {
  account_continue_billing?: true;
  accountFor(request: AccountRequest | undefined, options?: { deadlineMs?: number; signal?: AbortSignal }): Promise<RoutingChoice | RoutingRefusal | null>;
  report(report: unknown): void;
  turn_notes(): TurnNote[];
  cache(): CachePolicy | null;
  tool_wait(): { since: number } | null;
  account_choice(): string | null;
};
// The accessor an auth plugin finds on the process.
export type RoutingAccessor = (sessionId: unknown) => RoutingHandle | null;

// Each session's live turn notes, as the module listed them in its answer to the
// session's newest model request. Kept on the process, not on one plugin instance:
// OpenCode 2 sets the plugin up once per project folder, and the accessor any of them
// installed last serves every session. So are each session's cache policy, from the same
// answer, and its plan tool calls running in the module, by when each was handed over.
const NOTES = Symbol.for("thalamus.opencode2.turnNotes");
const CACHES = Symbol.for("thalamus.opencode2.cachePolicy");
const TOOL_WAITS = Symbol.for("thalamus.opencode2.toolWaits");
const ACCOUNT_CHOICES = Symbol.for("thalamus.opencode2.accountChoices");
const ACCESSOR = Symbol.for("cortexkit.routing");
const shared = globalThis as {
  [NOTES]?: Map<string, TurnNote[]>;
  [CACHES]?: Map<string, CachePolicy>;
  [TOOL_WAITS]?: Map<string, Set<{ since: number }>>;
  [ACCOUNT_CHOICES]?: Map<string, string>;
  [ACCESSOR]?: RoutingAccessor;
};
function notesBySession() {
  shared[NOTES] ??= new Map();
  return shared[NOTES];
}
function cachesBySession() {
  shared[CACHES] ??= new Map();
  return shared[CACHES];
}
function toolWaits() {
  shared[TOOL_WAITS] ??= new Map();
  return shared[TOOL_WAITS];
}

function validNote(note: unknown): note is TurnNote {
  const given = note as Partial<TurnNote> | null | undefined;
  return typeof given?.after_tool_use_id === "string" && given.after_tool_use_id !== ""
    && typeof given.text === "string";
}

// Keeps the turn notes the module listed for `sessionId` in a model request's answer,
// `[{after_tool_use_id, text}]` in landing order, for the accessor's `turn_notes()`. An
// answer listing none clears the session's, as does one that isn't a list.
export function rememberTurnNotes(sessionId: string, notes: unknown) {
  const sessions = notesBySession();
  const kept = Array.isArray(notes)
    ? notes.filter(validNote).map(({ after_tool_use_id, text }) => ({ after_tool_use_id, text }))
    : [];
  if (kept.length > 0) sessions.set(sessionId, kept);
  else sessions.delete(sessionId);
}

// The turn notes kept for `sessionId`, as its last answered request listed them. A fork
// carries its head's (index.ts `forkBase`).
export function keptTurnNotes(sessionId: string): readonly TurnNote[] | undefined {
  return notesBySession().get(sessionId);
}

// A copy of `policy` with only the members it has. A member is never present with an
// `undefined` value: common-auth's `sessionCachePolicy` checks members by key, and refuses
// the whole policy for an `hours` key beside any mode but `hours`.
function copyPolicy(policy: CachePolicy): CachePolicy {
  const copy: CachePolicy = {};
  if (policy.ttl !== undefined) copy.ttl = policy.ttl;
  if (policy.keep_warm !== undefined) copy.keep_warm = policy.keep_warm;
  if (policy.hours !== undefined) copy.hours = { ...policy.hours };
  return copy;
}

function validPolicy(policy: unknown): policy is CachePolicy {
  if (typeof policy !== "object" || policy === null || Array.isArray(policy)) return false;
  const { ttl, keep_warm, hours } = policy as Record<string, unknown>;
  const text = (value: unknown) => value === undefined || typeof value === "string";
  const window = hours as Record<string, unknown> | null | undefined;
  return text(ttl) && text(keep_warm) && (hours === undefined
    || (typeof window === "object" && window !== null && typeof window.from === "string"
      && typeof window.to === "string" && typeof window.tz === "string"));
}

// Keeps the cache policy the module listed for `sessionId` in a model request's answer
// (`cache`), for the accessor's `cache()`. The module has checked it against the
// contract; an answer listing `null`, or nothing usable, clears the session's.
export function rememberCache(sessionId: string, policy: unknown) {
  if (validPolicy(policy)) cachesBySession().set(sessionId, copyPolicy(policy));
  else cachesBySession().delete(sessionId);
}

// Keeps the name of the model, effort and speed that `sessionId`'s request goes out on, for
// the accessor's `account_choice()`. Called with each answer of the module to a request,
// before OpenCode's transport hooks, where the auth plugins read it. A request that goes out
// without asking the module changes none of the three. An answer without a usable name
// clears the session's, so that the plugin asks once per turn, as it does when the module
// is too old to send one.
export function rememberAccountChoice(sessionId: string, choice: unknown) {
  const sessions = shared[ACCOUNT_CHOICES] ??= new Map();
  if (requestId(choice)) sessions.set(sessionId, choice);
  else sessions.delete(sessionId);
}

// Counts a plan tool call of `sessionId` as running from `at` (now by default), until the
// function it answers is called, once the module answered the call or the plugin gave
// up on it.
export function toolCallStarted(sessionId: string | undefined, at = Date.now()): () => void {
  if (typeof sessionId !== "string" || !sessionId) return () => {};
  const waits = toolWaits();
  const call = { since: at };
  let calls = waits.get(sessionId);
  if (!calls) {
    calls = new Set();
    waits.set(sessionId, calls);
  }
  calls.add(call);
  return () => {
    const running = waits.get(sessionId);
    running?.delete(call);
    if (running?.size === 0) waits.delete(sessionId);
  };
}

// A cache touch the plugin reported, and whether its delivery to the module failed.
type Touch = { report: Record<string, unknown>; failed: boolean };
function isTouch(report: unknown): report is Record<string, unknown> {
  return typeof report === "object" && report !== null
    && (report as { kind?: unknown }).kind === "cache_touch";
}

function deadline(options: { deadlineMs?: number } | undefined) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked!)) : MAX_DEADLINE_MS;
}

// `asked`'s answer, or `undefined` once `signal` aborts: the caller has stopped waiting,
// so the answer is dropped even when it arrives in the same moment as the abort.
function unlessAborted<T>(asked: Promise<T>, signal: AbortSignal | undefined): Promise<T | undefined> {
  if (!signal) return asked;
  if (signal.aborted) return Promise.resolve(undefined);
  return new Promise((resolve, reject) => {
    const stop = () => resolve(undefined);
    signal.addEventListener("abort", stop, { once: true });
    asked.then(
      (answer) => {
        signal.removeEventListener("abort", stop);
        resolve(signal.aborted ? undefined : answer);
      },
      (error) => {
        signal.removeEventListener("abort", stop);
        reject(error);
      },
    );
  });
}

function valid(choice: RoutingChoice | null | undefined): choice is RoutingChoice {
  return !!(choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms)));
}

// Routing's refusal of an account request, for a plugin that asked with `refusals: true`.
// `code` is one of the runner contract's three account codes; `routing_code` is routing's
// own code and reason; the times say when to ask again and when the account's limit resets.
// `limit_window` names the limit that is used up (`five_hour`, `seven_day`, or `credit` for
// an API key's balance), when routing named one.
export type RoutingRefusal = {
  refused: { code: string; routing_code?: string; reason?: string; retry_after_secs?: number; resets_at_ms?: number; limit_window?: string };
};
const REFUSAL_CODES = ["account_limit_exhausted", "account_selection_refused", "account_selection_final", "concurrency_full"];

// The module's `refused` answer as the plugin gets it: only the members above, each
// checked, and nothing at all unless it names one of the codes above. `concurrency_full`
// (routing's capacity cap is full) always carries `resets_at_ms`, when to ask again.
function refusal(refused: unknown): RoutingRefusal | null {
  if (typeof refused !== "object" || refused === null) return null;
  const { code, routing_code, reason, retry_after_secs, resets_at_ms, limit_window } = refused as Record<string, unknown>;
  if (typeof code !== "string" || !REFUSAL_CODES.includes(code)) return null;
  const told: RoutingRefusal["refused"] = { code };
  if (typeof routing_code === "string") told.routing_code = routing_code;
  if (typeof reason === "string" && /^[a-z0-9._-]{1,64}$/.test(reason)) told.reason = reason;
  if (typeof retry_after_secs === "number" && Number.isFinite(retry_after_secs) && retry_after_secs >= 0) {
    told.retry_after_secs = retry_after_secs;
  }
  if (typeof resets_at_ms === "number" && Number.isSafeInteger(resets_at_ms) && resets_at_ms >= 0) {
    told.resets_at_ms = resets_at_ms;
  }
  if (typeof limit_window === "string" && /^[a-z0-9._-]{1,64}$/.test(limit_window)) told.limit_window = limit_window;
  return { refused: told };
}

// `call(path, body, ms)` posts to the module's plugin endpoint.
export function installRouting(call: ModuleCall) {
  // Reports are numbered per session, in the order the plugin made them.
  const sequences = new Map<string, number>();
  // Per session, the newest cache touch the plugin reported, until the module has it.
  // Only the newest touch matters, so a newer one replaces it; one whose delivery failed
  // goes again, under a new number, just before the session's next report.
  const touches = new Map<string, Touch>();
  function send(sessionId: string, report: unknown) {
    const sequence = (sequences.get(sessionId) ?? 0) + 1;
    sequences.set(sessionId, sequence);
    return onItsWay(sessionId,
      call(ROUTING, { session_id: sessionId, op: "report", sequence, report: reportFields(report) }));
  }
  function deliver(sessionId: string, touch: Touch) {
    touch.failed = false;
    void send(sessionId, touch.report).then(
      () => {
        if (touches.get(sessionId) === touch) touches.delete(sessionId);
      },
      () => {
        if (touches.get(sessionId) === touch) touch.failed = true;
      },
    );
  }
  shared[ACCESSOR] = (sessionId) => {
    if (typeof sessionId !== "string" || !sessionId) return null;
    return {
      account_continue_billing: true,
      async accountFor(request, options) {
        try {
          const paid = request?.account_continue_billing === true && request.refusals === true &&
            request.step === "main" && !request.warm_credential && requestId(request.request_id);
          const proof = request?.exhausted as Record<string, unknown> | undefined;
          const continuing = proof?.limit_window === "billing_exhausted";
          // An older module can take over mid-turn. It ignores unknown proof on account_for,
          // but never starts a new admission for the separate continue_billing operation.
          if (continuing && (!paid || request?.mode !== "continue" || !requestId(request.after) ||
            !requestId(proof.admission_id) || request.after === request.request_id)) return null;
          if (request?.account_continue_billing && request.mode === "continue" && !continuing) return null;
          if (options?.signal?.aborted) return null;
          const body: RoutingBody = { session_id: sessionId, op: continuing ? "continue_billing" : "account_for", provider: request?.provider, model: request?.modelId };
          if (paid) body.account_continue_billing = true;
          if (request?.hold_wait_max_s !== undefined) body.hold_wait_max_s = request.hold_wait_max_s;
          if (typeof request?.warm_credential === "string" && request.warm_credential) body.warm_credential = request.warm_credential;
          if (request?.candidates !== undefined) body.candidates = request.candidates;
          if (requestId(request?.request_id)) body.account_request_id = request.request_id;
          if (request?.mode === "continue") {
            body.mode = "continue";
            if (requestId(request.after)) body.after = request.after;
            if (request.exhausted && typeof request.exhausted === "object" && !Array.isArray(request.exhausted)) {
              body.exhausted = reportFields(request.exhausted);
            }
          }
          const asks = request?.refusals === true;
          if (asks) body.refusals = true;
          if (request?.waits_for_capacity === true) body.waits_for_capacity = true;
          if (request?.paid_credits === true) body.paid_credits = true;
          if (asks && request?.waits_for_selection === true) body.waits_for_selection = true;
          // A main model step of the run, checked against its spending limits; a plugin marks
          // only those, never titles, summaries or warms. `step` goes only with `refusals`.
          if (asks && request?.step === "main") body.step = "main";
          // The module waits on routing a little less than this, so its answer, a
          // refusal to wait on included, reaches the plugin before the plugin gives up.
          const wait = deadline(options);
          body.deadline_ms = wait;
          const asked = call(ROUTING, body, wait);
          const reply = await unlessAborted(asked, options?.signal);
          if (reply === undefined && options?.signal?.aborted) {
            // The caller has gone, so a choice the module answers now goes unused. It is
            // handed back, so routing frees the account's reserved place for that request
            // (it counts against the account's concurrency cap) at once, instead of
            // holding it until the reservation expires.
            void asked.then((late) => {
              if (valid(late?.choice) && typeof late?.ask === "string") {
                void call(ROUTING, { session_id: sessionId, op: "unused", ask: late.ask }).catch(() => {});
              }
            }, () => {});
            return null;
          }
          if (valid(reply?.choice)) {
            if (continuing && (reply.choice.continued_from !== proof.admission_id ||
              reply.choice.admission_id !== proof.admission_id || reply.choice.account_id === proof.account ||
              !reply.choice.credential_id || reply.choice.credential_id === proof.credential_id)) return null;
            if (hasTiers(request?.provider) && typeof request?.modelId === "string") {
              rememberChosenTier(sessionId, request.modelId, reply.service_tier_chosen);
            }
            const { paid_credits, ...choice } = reply.choice;
            return request?.paid_credits === true && paid_credits === true ? { ...choice, paid_credits } : choice;
          }
          return asks ? refusal(reply?.refused) : null;
        } catch {
          return null;
        }
      },
      // Fire and forget: an options argument is accepted and ignored, since nothing waits.
      // The plugin never retries; a cache touch the module didn't get goes again here.
      report(report) {
        try {
          const waiting = touches.get(sessionId);
          if (isTouch(report)) {
            const touch: Touch = { report: { ...report }, failed: false };
            touches.set(sessionId, touch);
            deliver(sessionId, touch);
            return;
          }
          if (waiting?.failed) deliver(sessionId, waiting);
          void send(sessionId, report).catch(() => {});
        } catch {}
      },
      // Every live turn note the module placed in this session, in landing order, as
      // `[{after_tool_use_id, text}]`: the auth plugin puts each one after that tool call's
      // result as a turn-scoped system message. Synchronous, from the module's answer to
      // the session's newest model request; each call answers fresh copies.
      turn_notes() {
        return (notesBySession().get(sessionId) ?? []).map((note) => ({ ...note }));
      },
      // The cache policy of the session's current run, exactly the members the module
      // listed in its answer to the session's newest model request, or `null` when it
      // listed none or answered no request since this server started: the auth plugin
      // then keeps its own settings. Synchronous; each call answers a fresh copy.
      cache() {
        const policy = cachesBySession().get(sessionId);
        return policy ? copyPolicy(policy) : null;
      },
      // `{since}`, the start in epoch milliseconds of the oldest plan tool call of this
      // session the plugin has handed to the module and not had answered, or `null` while
      // none runs. Every plan tool runs through the plugin, and built-in tools are denied.
      tool_wait() {
        const calls = toolWaits().get(sessionId);
        if (!calls?.size) return null;
        return { since: Math.min(...[...calls].map((started) => started.since)) };
      },
      // The name the module gave to the model, effort and speed of the session's newest
      // request, or `null` when it gave none. Synchronous.
      account_choice() {
        return shared[ACCOUNT_CHOICES]?.get(sessionId) ?? null;
      },
    };
  };
}
