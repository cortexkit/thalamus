// An auth plugin in Pi looks up `globalThis[Symbol.for("cortexkit.routing")]` when it
// chooses an account, the same accessor our OpenCode bridge plugin exposes. For a Pi
// session attached to Thalamus as a head, the extension relays the plugin's request to
// the module, which asks routing under the head's session scope. Anything else gets
// `null`, and the plugin keeps its own choice. A plugin that asks with `refusals: true` is
// also told when routing refused the request an account, as `{refused: {...}}`, and then
// sends nothing; a router that couldn't be asked still answers `null`, unless the plugin
// also asked with `waits_for_selection` (see `AccountRequest`). The same handle
// lists the session's turn notes (`turn_notes()`), which the Anthropic auth plugin places
// in the request it writes, and takes its reports about them. It lists the session's plan
// notes too (`plan_notes()`, head/plan-notes.ts), which the same plugin places after the
// user message that started their run. It also answers the cache
// policy of the session's current run (`cache()`), as the OpenCode bridge plugin's handle
// does (opencode2-plugin/thalamus/routing.ts): the auth plugin then takes the cache
// lifetime and keep-warm mode from the plan rather than its own settings. Like that
// handle, it says whether a plan tool call is running (`tool_wait()`), which the auth
// plugin reads to keep the cache warm only during a tool wait (`keep_warm: "tool_waits"`).
// And it answers
// the run's output cap (`max_output_tokens()`), which the plugin applies to every
// request's `max_tokens`.
//
// A fork's model call (head/forks.ts) names the fork's own session. Its handle relays on
// the head's connection, naming the fork, and the module answers from the fork's own
// admission: the head's account, or a refusal. Its turn notes are the ones the fork's
// base request was sent with, so a head that moved on doesn't change the fork's request.
// It has no cache policy: a fork never warms the head's cache.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request. It
// may also pass `signal`: once that aborts, the ask answers `null` at once, and a choice
// the module answers after the abort, or in the same moment, goes unused.
import type { ExtensionAPI } from "../host.ts";
import type { HeadSession } from "./bootstrap.ts";
import type { HeadConnection } from "./connect.ts";
import type { HeldPlanNote, PlanNotes } from "./plan-notes.ts";
import type { CachePolicy, RoutingChoice, TurnNote } from "../wire.ts";
import { hasTiers, rememberChosenTier } from "./service-tier.ts";

export const MAX_DEADLINE_MS = 2000;

// What an auth plugin passes when it asks for an account: the provider and model the
// request goes to.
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
  plan_notes(): { after_user_timestamp: number; texts: string[] }[];
  cache(): CachePolicy | null;
  tool_wait(): { since: number } | null;
  max_output_tokens(): number | null;
};
// The accessor an auth plugin finds on the process.
export type RoutingAccessor = (sessionId: string) => RoutingHandle | null;
const ACCESSOR = Symbol.for("cortexkit.routing");
const shared = globalThis as { [ACCESSOR]?: RoutingAccessor };

// The reports on their way to the module, per session. The module learns of a failed request
// from Pi, by another way, and a report about the same request can say what the failure means:
// that the plan's limit is used up, and until when. So Pi stores a failed reply only once the
// reports made before it have arrived (`registerFailureReports`), but never waits longer than this.
const REPORT_WAIT_MS = 1000;
const underWay = new Map<string, Set<Promise<unknown>>>();

function onItsWay(sessionId: string, report: Promise<unknown>) {
  const reports = underWay.get(sessionId) ?? new Set();
  underWay.set(sessionId, reports.add(report));
  const over = () => {
    reports.delete(report);
    if (reports.size === 0 && underWay.get(sessionId) === reports) underWay.delete(sessionId);
  };
  report.then(over, over);
}

export async function reportsTaken(sessionId: string): Promise<void> {
  const reports = underWay.get(sessionId);
  if (!reports) return;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<void>((resolve) => { timer = setTimeout(resolve, REPORT_WAIT_MS); });
  await Promise.race([Promise.allSettled([...reports]), late]);
  clearTimeout(timer);
}

// Pi waits for its `message_end` handlers before it stores a message or tells the module of it.
export function registerFailureReports(pi: ExtensionAPI) {
  pi.on("message_end", async (event, ctx) => {
    const message = event?.message;
    if (message?.role !== "assistant" || message.stopReason !== "error") return undefined;
    const session = ctx?.sessionManager?.getSessionId?.();
    if (typeof session === "string") await reportsTaken(session);
    return undefined;
  });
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
  return !!choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms));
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

// The turn notes of a module answer worth keeping: each `{after_tool_use_id, text}` with a
// non-empty anchor and string text, in the answer's order, and nothing else.
export function validTurnNotes(notes: unknown): TurnNote[] {
  return Array.isArray(notes)
    ? notes
      .filter((note: Partial<TurnNote> | null | undefined) => typeof note?.after_tool_use_id === "string" && note.after_tool_use_id !== ""
        && typeof note.text === "string")
      .map(({ after_tool_use_id, text }: TurnNote) => ({ after_tool_use_id, text }))
    : [];
}

// A cache policy from the module's answer worth keeping: an object whose `ttl` and
// `keep_warm` are strings when present, and whose `hours`, when present, names `from`,
// `to` and `tz`. The module has checked it against the contract; this only keeps a
// malformed answer from reaching the auth plugin.
export function validCachePolicy(policy: unknown): policy is CachePolicy {
  if (typeof policy !== "object" || policy === null || Array.isArray(policy)) return false;
  const { ttl, keep_warm, hours } = policy as Record<string, unknown>;
  const text = (value: unknown) => value === undefined || typeof value === "string";
  const window = hours as Record<string, unknown> | null | undefined;
  return text(ttl) && text(keep_warm) && (hours === undefined
    || (typeof window === "object" && window !== null && typeof window.from === "string"
      && typeof window.to === "string" && typeof window.tz === "string"));
}

// A copy holding only the policy's own members, so neither the module's answer nor the
// auth plugin's edits reach each other.
export function copyCachePolicy(policy: CachePolicy): CachePolicy {
  const copy: CachePolicy = {};
  if (policy.ttl !== undefined) copy.ttl = policy.ttl;
  if (policy.keep_warm !== undefined) copy.keep_warm = policy.keep_warm;
  if (policy.hours !== undefined) copy.hours = { from: policy.hours.from, to: policy.hours.to, tz: policy.hours.tz };
  return copy;
}

// The output cap a module answer's `limits` name: a positive whole number of tokens, or
// null for none (or a malformed answer, so the plugin keeps its own value).
export function validOutputCap(limits: unknown): number | null {
  const cap = (limits as { max_output_tokens?: unknown } | null | undefined)?.max_output_tokens;
  return typeof cap === "number" && Number.isSafeInteger(cap) && cap > 0 ? cap : null;
}

// What a fork's session is relayed under: its head's session and connection, and the
// turn notes and plan notes its base request was sent with.
export type ForkRoute = { head: string; connection: HeadConnection; turnNotes: TurnNote[]; planNotes?: HeldPlanNote[]; runId?: string };

// `session(id)` answers the attached head for a Pi session id, or nothing. `turnNotes(id)`
// answers the session's live turn notes as the module listed them in its answer to the
// session's newest model request, `planNotes(id)` the session's plan notes
// (head/plan-notes.ts), `cache(id)` the cache policy the module listed for the session's
// current run, `toolWait(id)` when the session's oldest running plan tool call was handed
// to the module, and `outputCap(id)` that run's output cap, or nothing. `fork(id)` answers
// a fork's session while its question is being asked.
export function installRouting({ session, turnNotes = () => [], planNotes = () => undefined, cache = () => undefined, toolWait = () => null, outputCap = () => undefined, fork = () => undefined, stale = () => undefined }: {
  session: (id: string) => Pick<HeadSession, "connection"> | undefined;
  turnNotes?: (id: string) => unknown;
  planNotes?: (id: string) => PlanNotes | undefined;
  cache?: (id: string) => unknown;
  toolWait?: (id: string) => { since: number } | null;
  outputCap?: (id: string) => number | undefined;
  fork?: (id: string) => ForkRoute | undefined;
  // The refusal for a request that isn't to be sent (head/model-change.ts).
  stale?: (id: string) => RoutingRefusal | undefined;
}) {
  const sequences = new WeakMap<HeadConnection, number>();
  shared[ACCESSOR] = (sessionId) => {
    const forked = session(sessionId) ? undefined : fork(sessionId);
    const connection = forked ? forked.connection : session(sessionId)?.connection;
    if (!connection?.routing) return null;
    const named = forked ? { fork_session: sessionId, ...(forked.runId ? { run_id: forked.runId } : {}) } : {};
    // The head may detach or re-attach while a plugin holds this handle; a handle for
    // a connection no longer serving the session answers nothing, as if the accessor
    // were absent. A fork's handle lasts while its question is asked on that connection.
    const served = () => (forked ? fork(sessionId) === forked : session(sessionId)?.connection === connection);
    const gone = (asks: boolean): RoutingRefusal | null => forked && asks
      ? { refused: { code: "account_selection_refused", routing_code: "fork_not_asking" } }
      : null;
    return {
      ...(forked ? {} : { account_continue_billing: true as const }),
      async accountFor(request, options) {
        try {
          const paid = !forked && request?.account_continue_billing === true && request.refusals === true &&
            request.step === "main" && !request.warm_credential && requestId(request.request_id);
          const proof = request?.exhausted as Record<string, unknown> | undefined;
          const continuing = proof?.limit_window === "billing_exhausted";
          // An older module can take over mid-turn. It ignores unknown proof on account_for,
          // but never starts a new admission for the separate continue_billing operation.
          if (continuing && (!paid || request?.mode !== "continue" || !requestId(request.after) ||
            !requestId(proof.admission_id) || request.after === request.request_id)) return null;
          if (request?.account_continue_billing && request.mode === "continue" && !continuing) return null;
          const asks = request?.refusals === true;
          if (options?.signal?.aborted) return null;
          if (!served()) return gone(asks);
          const refused = forked || request?.warm_credential ? undefined : stale(sessionId);
          if (refused) return asks ? refused : null;
          const wait = deadline(options);
          const hold = request?.hold_wait_max_s;
          const asked = connection.routing(
            { op: continuing ? "continue_billing" : "account_for", provider: request?.provider, model: request?.modelId, ...(asks ? { refusals: true as const } : {}),
              ...(paid ? { account_continue_billing: true as const } : {}),
              ...(typeof hold === "number" && Number.isInteger(hold) ? { hold_wait_max_s: hold } : {}),
              ...(typeof request?.warm_credential === "string" && request.warm_credential ? { warm_credential: request.warm_credential } : {}),
              ...(request?.candidates === undefined ? {} : { candidates: request.candidates }),
              ...(requestId(request?.request_id) ? { account_request_id: request.request_id } : {}),
              ...(request?.mode === "continue" ? {
                mode: "continue" as const,
                ...(requestId(request.after) ? { after: request.after } : {}),
                ...(request.exhausted && typeof request.exhausted === "object" && !Array.isArray(request.exhausted)
                  ? { exhausted: reportFields(request.exhausted) } : {}),
              } : {}),
              ...(request?.waits_for_capacity === true ? { waits_for_capacity: true as const } : {}),
              ...(request?.paid_credits === true ? { paid_credits: true as const } : {}),
              ...(asks && request?.waits_for_selection === true ? { waits_for_selection: true as const } : {}),
              // A main model step of the run, checked against its spending limits; a plugin
              // marks only those, never summaries or warms. `step` goes only with `refusals`.
              ...(asks && request?.step === "main" ? { step: "main" as const } : {}),
              // The module waits on routing a little less than this, so its answer, a
              // refusal to wait on included, reaches the plugin before the plugin gives up.
              deadline_ms: wait,
              ...named },
            wait,
          );
          const reply = await unlessAborted(asked, options?.signal);
          if (reply === undefined && options?.signal?.aborted) {
            // The caller has gone, so a choice the module answers now goes unused. It is
            // handed back, so routing frees the account's reserved place for that request
            // (it counts against the account's concurrency cap) at once, instead of
            // holding it until the reservation expires.
            void asked.then((late) => {
              if (valid(late?.choice) && typeof late?.ask === "string" && served()) {
                void connection.routing({ op: "unused", ask: late.ask, ...named }, wait).catch(() => {});
              }
            }, () => {});
            return null;
          }
          if (!served()) return gone(asks);
          if (valid(reply?.choice)) {
            if (continuing && (reply.choice.continued_from !== proof.admission_id ||
              reply.choice.admission_id !== proof.admission_id || reply.choice.account_id === proof.account ||
              !reply.choice.credential_id || reply.choice.credential_id === proof.credential_id)) return null;
            if (!forked && hasTiers(request?.provider) && typeof request?.modelId === "string") {
              rememberChosenTier(sessionId, request.modelId, reply!.service_tier_chosen);
            }
            const { paid_credits, ...choice } = reply!.choice!;
            return request?.paid_credits === true && paid_credits === true ? { ...choice, paid_credits } : choice;
          }
          return asks ? refusal(reply?.refused) : null;
        } catch {
          return null;
        }
      },
      // Fire and forget: an options argument is accepted and ignored, since nothing waits.
      // A plan note the plugin couldn't anchor is named by its timestamp, which the module
      // doesn't know: it is reported under the entry the note follows, and dropped for a
      // fork, whose base request isn't the head's.
      report(report) {
        try {
          if (!served()) return;
          let sent = report;
          const { kind, after_user_timestamp: at } = (report ?? {}) as { kind?: unknown; after_user_timestamp?: unknown };
          if (kind === "plan_note_unanchored") {
            const after = !forked && typeof at === "number" ? planNotes(sessionId)?.anchorOf(at) : undefined;
            if (after === undefined) return;
            sent = { kind, after };
          }
          const sequence = (sequences.get(connection) ?? 0) + 1;
          sequences.set(connection, sequence);
          onItsWay(sessionId, connection.routing({ op: "report", sequence, report: reportFields(sent), ...named }));
        } catch {}
      },
      // Every live turn note the module placed in this session, in landing order, as
      // `[{after_tool_use_id, text}]`: the auth plugin puts each one after that tool call's
      // result as a turn-scoped system message. Synchronous; each call answers fresh
      // copies, and none once the head no longer serves the session.
      turn_notes() {
        try {
          if (!served()) return [];
          const notes = forked ? fork(sessionId)?.turnNotes : turnNotes(sessionId);
          return Array.isArray(notes) ? notes.map((note: TurnNote) => ({ ...note })) : [];
        } catch {
          return [];
        }
      },
      // Every plan note the session's requests carry, oldest first, as
      // `[{after_user_timestamp, texts}]`: the auth plugin puts each text, as an in-array
      // system message, right after the user message with that timestamp, with the same
      // bytes on every request. Synchronous; each call answers fresh copies, and none once
      // the head no longer serves the session.
      plan_notes() {
        try {
          if (!served()) return [];
          const notes = forked ? fork(sessionId)?.planNotes : planNotes(sessionId)?.held();
          return (notes ?? []).map(({ after_user_timestamp, texts }) => ({ after_user_timestamp, texts: [...texts] }));
        } catch {
          return [];
        }
      },
      // The cache policy of the session's current run, exactly the members the module
      // listed, or `null` when it listed none, answered nothing since this extension
      // loaded, or the session is a fork: the auth plugin then keeps its own settings.
      // Synchronous; each call answers a fresh copy.
      cache() {
        try {
          if (forked || !served()) return null;
          const policy = cache(sessionId);
          return validCachePolicy(policy) ? copyCachePolicy(policy) : null;
        } catch {
          return null;
        }
      },
      // `{since}`, the start in epoch milliseconds of the oldest plan tool call of this
      // session that the module is running, or `null` while none runs, for an unattached
      // head, or for a fork. Read afresh each call; each call answers a fresh object.
      tool_wait() {
        try {
          if (forked || !served()) return null;
          const wait = toolWait(sessionId);
          return wait ? { since: wait.since } : null;
        } catch {
          return null;
        }
      },
      // The output cap of the session's current run (llm-runner `max_output_tokens`): a
      // positive whole number of tokens, which the auth plugin applies as
      // `min(max_tokens, cap)` on every request of the run, or `null` for none, an
      // unattached head or a fork (a fork's question runs no run of the head's).
      // Synchronous.
      max_output_tokens() {
        try {
          if (forked || !served()) return null;
          return outputCap(sessionId) ?? null;
        } catch {
          return null;
        }
      },
    };
  };
}
