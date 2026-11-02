// An auth plugin in Pi looks up `globalThis[Symbol.for("cortexkit.routing")]` when it
// chooses an account, the same accessor our OpenCode bridge plugin exposes. For a Pi
// session attached to Thalamus as a head, the extension relays the plugin's request to
// the module, which asks routing under the head's session scope. Anything else gets
// `null`, and the plugin keeps its own choice.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request.
export const MAX_DEADLINE_MS = 2000;

function deadline(options) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked)) : MAX_DEADLINE_MS;
}

function valid(choice) {
  return choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms));
}

// `session(id)` answers the attached head for a Pi session id, or nothing.
export function installRouting({ session }) {
  const sequences = new WeakMap();
  globalThis[Symbol.for("cortexkit.routing")] = (sessionId) => {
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
          return served() && valid(choice) ? choice : null;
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
    };
  };
}
