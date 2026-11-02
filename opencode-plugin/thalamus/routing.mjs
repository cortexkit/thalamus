import { randomUUID } from "node:crypto";
import { exchange, PROTOCOL_VERSION } from "./transport.mjs";

// Auth plugins load first and look up this symbol when choosing an account.
// Only the bridge's admitted, runner-managed sessions may use its credential.
// A caller may pass a shorter deadline, `{ deadlineMs }`. No call waits more than
// MAX_DEADLINE_MS, because an account choice sits in front of the provider request.
export const MAX_DEADLINE_MS = 2000;

function deadline(options) {
  const asked = options?.deadlineMs;
  return Number.isFinite(asked) ? Math.min(MAX_DEADLINE_MS, Math.max(0, asked)) : MAX_DEADLINE_MS;
}

export function installRouting({ settings, sessions, now = () => performance.now() }) {
  const sequences = new WeakMap();
  globalThis[Symbol.for("cortexkit.routing")] = (sessionId) => {
    const state = sessions.get(sessionId);
    if (!settings || !state?.admitted || !state.runnerManaged) return null;
    const served = () => sessions.get(sessionId) === state && state.admitted && state.runnerManaged;
    const send = (payload, waitMs = MAX_DEADLINE_MS) => exchange(settings, "/bridge/v2/routing", {
      protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionId, ...payload,
    }, now() + waitMs, now);
    return {
      async accountFor(request, options) {
        try {
          if (!served()) return null;
          // The auth plugin may say how long routing can hold this conversation on a
          // blocked account (`hold_wait_max_s`); the module checks and forwards it.
          const payload = { op: "account_for", provider: request.provider, model: request.modelId };
          if (request.hold_wait_max_s !== undefined) payload.hold_wait_max_s = request.hold_wait_max_s;
          const reply = await send(payload, deadline(options));
          const choice = reply.choice;
          if (!served() || !choice || typeof choice.account_id !== "string" ||
              (choice.credential_id !== undefined && typeof choice.credential_id !== "string") ||
              (choice.hold !== undefined && !Number.isFinite(choice.hold?.retry_after_ms))) return null;
          return choice;
        } catch { return null; }
      },
      // Fire and forget: an options argument is accepted and ignored, since nothing waits.
      report(report) {
        try {
          if (!served()) return;
          const sequence = (sequences.get(state) ?? 0) + 1;
          sequences.set(state, sequence);
          void send({ op: "report", sequence, report }).catch(() => {});
        } catch {}
      },
    };
  };
}
