// An auth plugin looks up `globalThis[Symbol.for("cortexkit.routing")]` when it chooses an
// account for a request. Every session on this server is hosted by the module, so the
// accessor relays the plugin's request to the module, which asks routing for the
// session's active run. Any failure answers `null`, and the plugin keeps its own choice.
//
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits longer than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request.
export const MAX_DEADLINE_MS = 2000;

const ROUTING = "/oc2/routing";

function deadline(options) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked)) : MAX_DEADLINE_MS;
}

function valid(choice) {
  return choice && typeof choice.account_id === "string"
    && (choice.credential_id === undefined || typeof choice.credential_id === "string")
    && (choice.hold === undefined || Number.isFinite(choice.hold?.retry_after_ms));
}

// `call(path, body, ms)` posts to the module's plugin endpoint.
export function installRouting(call) {
  // Reports are numbered per session, in the order the plugin made them.
  const sequences = new Map();
  globalThis[Symbol.for("cortexkit.routing")] = (sessionId) => {
    if (typeof sessionId !== "string" || !sessionId) return null;
    return {
      async accountFor(request, options) {
        try {
          const body = { session_id: sessionId, op: "account_for", provider: request?.provider, model: request?.modelId };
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
    };
  };
}
