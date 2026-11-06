// An auth plugin in Pi looks up `globalThis[Symbol.for("cortexkit.routing")]` when it
// chooses an account, the same accessor our OpenCode bridge plugin exposes. For a Pi
// session attached to Thalamus as a head, the extension relays the plugin's request to
// the module, which asks routing under the head's session scope. Anything else gets
// `null`, and the plugin keeps its own choice. The same handle lists the session's turn
// notes (`turn_notes()`), which the Anthropic auth plugin places in the request it
// writes, and takes its reports about them.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request.
import type { HeadSession } from "./bootstrap.ts";
import type { HeadConnection } from "./connect.ts";
import type { RoutingChoice, TurnNote } from "../wire.ts";

export const MAX_DEADLINE_MS = 2000;

// What an auth plugin passes when it asks for an account: the provider and model the
// request goes to.
export type AccountRequest = { provider?: string; modelId?: string };
// The handle the routing accessor answers for one session.
export type RoutingHandle = {
  accountFor(request: AccountRequest | undefined, options?: { deadlineMs?: number }): Promise<RoutingChoice | null>;
  report(report: unknown): void;
  turn_notes(): TurnNote[];
};
// The accessor an auth plugin finds on the process.
export type RoutingAccessor = (sessionId: string) => RoutingHandle | null;
const ACCESSOR = Symbol.for("cortexkit.routing");
const shared = globalThis as { [ACCESSOR]?: RoutingAccessor };

function deadline(options: { deadlineMs?: number } | undefined) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked!)) : MAX_DEADLINE_MS;
}

function valid(choice: RoutingChoice | null | undefined): choice is RoutingChoice {
  return !!choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms));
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

// `session(id)` answers the attached head for a Pi session id, or nothing. `turnNotes(id)`
// answers the session's live turn notes as the module listed them in its answer to the
// session's newest model request.
export function installRouting({ session, turnNotes = () => [] }: {
  session: (id: string) => Pick<HeadSession, "connection"> | undefined;
  turnNotes?: (id: string) => unknown;
}) {
  const sequences = new WeakMap<HeadConnection, number>();
  shared[ACCESSOR] = (sessionId) => {
    const connection = session(sessionId)?.connection;
    if (!connection?.routing) return null;
    // The head may detach or re-attach while a plugin holds this handle; a handle for
    // a connection no longer serving the session answers nothing, as if the accessor
    // were absent.
    const served = () => session(sessionId)?.connection === connection;
    return {
      async accountFor(request, options) {
        try {
          if (!served()) return null;
          const wait = deadline(options);
          const reply = await connection.routing(
            { op: "account_for", provider: request?.provider, model: request?.modelId },
            wait,
          );
          const choice = reply?.choice;
          return served() && valid(choice) ? choice! : null;
        } catch {
          return null;
        }
      },
      // Fire and forget: an options argument is accepted and ignored, since nothing waits.
      report(report) {
        try {
          if (!served()) return;
          const sequence = (sequences.get(connection) ?? 0) + 1;
          sequences.set(connection, sequence);
          void connection.routing({ op: "report", sequence, report }).catch(() => {});
        } catch {}
      },
      // Every live turn note the module placed in this session, in landing order, as
      // `[{after_tool_use_id, text}]`: the auth plugin puts each one after that tool call's
      // result as a turn-scoped system message. Synchronous; each call answers fresh
      // copies, and none once the head no longer serves the session.
      turn_notes() {
        try {
          if (!served()) return [];
          const notes = turnNotes(sessionId);
          return Array.isArray(notes) ? notes.map((note: TurnNote) => ({ ...note })) : [];
        } catch {
          return [];
        }
      },
    };
  };
}
