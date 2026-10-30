import { randomUUID } from "node:crypto";
import { exchange, PROTOCOL_VERSION } from "./transport.mjs";

// Auth plugins load first and look up this symbol when choosing an account.
// Only the bridge's admitted, runner-managed sessions may use its credential.
export function installRouting({ settings, sessions, now = () => performance.now() }) {
  const sequences = new WeakMap();
  globalThis[Symbol.for("cortexkit.routing")] = (sessionId) => {
    const state = sessions.get(sessionId);
    if (!settings || !state?.admitted || !state.runnerManaged) return null;
    const served = () => sessions.get(sessionId) === state && state.admitted && state.runnerManaged;
    const send = (payload) => exchange(settings, "/bridge/v2/routing", {
      protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionId, ...payload,
    }, now() + 2000, now);
    return {
      async accountFor(request) {
        try {
          if (!served()) return null;
          const reply = await send({ op: "account_for", provider: request.provider, model: request.modelId });
          const choice = reply.choice;
          if (!served() || !choice || typeof choice.account_id !== "string" ||
              (choice.credential_id !== undefined && typeof choice.credential_id !== "string") ||
              (choice.hold !== undefined && !Number.isFinite(choice.hold?.retry_after_ms))) return null;
          return choice;
        } catch { return null; }
      },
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
