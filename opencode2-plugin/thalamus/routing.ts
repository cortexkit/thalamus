// An auth plugin looks up `globalThis[Symbol.for("cortexkit.routing")]` when it chooses an
// account for a request. Every session on this server is hosted by the module, so the
// accessor relays the plugin's request to the module, which asks routing for the
// session's active run. Any failure answers `null`, and the plugin keeps its own choice.
// The same handle lists the session's turn notes (`turn_notes()`), which the Anthropic
// auth plugin places in the request it writes, and takes its reports about them.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request.
import type { ModuleCall, RoutingBody, RoutingChoice, TurnNote } from "./wire.ts";

export const MAX_DEADLINE_MS = 2000;

const ROUTING = "/oc2/routing";

// What an auth plugin passes when it asks for an account: the provider and model the
// request goes to, and how long it can wait out a held account.
export type AccountRequest = { provider?: string; modelId?: string; hold_wait_max_s?: number };
// The handle the routing accessor answers for one session.
export type RoutingHandle = {
  accountFor(request: AccountRequest | undefined, options?: { deadlineMs?: number }): Promise<RoutingChoice | null>;
  report(report: unknown): void;
  turn_notes(): TurnNote[];
};
// The accessor an auth plugin finds on the process.
export type RoutingAccessor = (sessionId: unknown) => RoutingHandle | null;

// Each session's live turn notes, as the module listed them in its answer to the
// session's newest model request. Kept on the process, not on one plugin instance:
// OpenCode 2 sets the plugin up once per project folder, and the accessor any of them
// installed last serves every session.
const NOTES = Symbol.for("thalamus.opencode2.turnNotes");
const ACCESSOR = Symbol.for("cortexkit.routing");
const shared = globalThis as { [NOTES]?: Map<string, TurnNote[]>; [ACCESSOR]?: RoutingAccessor };
function notesBySession() {
  shared[NOTES] ??= new Map();
  return shared[NOTES];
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

function deadline(options: { deadlineMs?: number } | undefined) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked!)) : MAX_DEADLINE_MS;
}

function valid(choice: RoutingChoice | null | undefined): choice is RoutingChoice {
  return !!(choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms)));
}

// `call(path, body, ms)` posts to the module's plugin endpoint.
export function installRouting(call: ModuleCall) {
  // Reports are numbered per session, in the order the plugin made them.
  const sequences = new Map<string, number>();
  shared[ACCESSOR] = (sessionId) => {
    if (typeof sessionId !== "string" || !sessionId) return null;
    return {
      async accountFor(request, options) {
        try {
          const body: RoutingBody = { session_id: sessionId, op: "account_for", provider: request?.provider, model: request?.modelId };
          if (request?.hold_wait_max_s !== undefined) body.hold_wait_max_s = request.hold_wait_max_s;
          const choice = (await call(ROUTING, body, deadline(options)))?.choice;
          return valid(choice) ? choice : null;
        } catch {
          return null;
        }
      },
      // Fire and forget: an options argument is accepted and ignored, since nothing waits.
      report(report) {
        try {
          const sequence = (sequences.get(sessionId) ?? 0) + 1;
          sequences.set(sessionId, sequence);
          void call(ROUTING, { session_id: sessionId, op: "report", sequence, report }).catch(() => {});
        } catch {}
      },
      // Every live turn note the module placed in this session, in landing order, as
      // `[{after_tool_use_id, text}]`: the auth plugin puts each one after that tool call's
      // result as a turn-scoped system message. Synchronous, from the module's answer to
      // the session's newest model request; each call answers fresh copies.
      turn_notes() {
        return (notesBySession().get(sessionId) ?? []).map((note) => ({ ...note }));
      },
    };
  };
}
