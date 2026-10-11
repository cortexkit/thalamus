import { randomUUID } from "node:crypto";
import { loadPinnedAdapter, magicContextLane } from "./magic-context.mjs";
import {
  CAPABILITIES, DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION,
  encode, exchange, failure, settingsFromEnv, within,
} from "./transport.mjs";

export const QUEUE_CAPACITY = 64;
export const SESSION_CAPACITY = 128;

function identity(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) {
    throw failure("invalid_identity");
  }
  return value;
}

function eventSession(event) {
  const props = event?.properties;
  return typeof event?.type === "string" && event.type.startsWith("session.") && props?.info?.id
    ? props.info.id
    : props?.sessionID ?? props?.info?.sessionID ?? props?.part?.sessionID;
}

export function createBridge({ env = process.env, now = () => performance.now(), loadMagicContext = loadPinnedAdapter, report = (entry) => {
  process.stderr.write(JSON.stringify(entry) + "\n");
} } = {}) {
  let settings;
  try {
    settings = settingsFromEnv(env);
  } catch {
    // Keep hooks installed: OpenCode can otherwise continue without model-send protection after a loader error.
  }
  const sessions = new Map();
  const queue = [];
  const waiters = [];
  let active = false;
  let sequence = 0;
  let overflow = 0;
  let failed = 0;

  function envelope(sessionID) {
    return { protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: identity(sessionID) };
  }

  function diagnostic(code, hook, seq, reason) {
    report({ code, hook, sequence: seq, reason, loss: { overflow, failed } });
  }

  async function admit(sessionID, deadline) {
    identity(sessionID);
    if (!settings) throw failure("invalid_launch_settings");
    let state = sessions.get(sessionID);
    if (!state) {
      if (sessions.size >= SESSION_CAPACITY) throw failure("session_capacity");
      state = { admitted: false, pending: null, lane: null, firstStep: true };
      sessions.set(sessionID, state);
    }
    if (state.admitted) return;
    if (!state.pending) {
      state.pending = (async () => {
        const reply = await exchange(settings, "/bridge/v2/admit", {
          ...envelope(sessionID), plugin_version: PLUGIN_VERSION,
          opencode_version: settings.version, capabilities: CAPABILITIES,
        }, now() + DEADLINE_MS, now);
        if (reply.decision === "prepare") {
          const binding = reply.magic_context;
          if (binding?.enabled !== true || binding.session !== sessionID || binding.harness !== "opencode") throw failure("invalid_reply");
          let lane;
          let reason = null;
          try {
            lane = magicContextLane(await loadMagicContext(binding), { now });
          } catch {
            reason = "magic_context_adapter_unavailable";
          }
          const ready = await exchange(settings, "/bridge/v2/magic-context/ready", {
            ...envelope(sessionID), ready: reason === null, last_failure: reason,
          }, now() + DEADLINE_MS, now);
          if (reason || ready.decision !== "allow") throw failure("magic_context_not_ready");
          state.lane = lane;
        } else if (reply.decision !== "allow" || reply.magic_context !== null) {
          throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
        }
        state.admitted = true;
      })().finally(() => { state.pending = null; });
    }
    await within(state.pending, deadline, now);
  }

  function startAdmission(sessionID) {
    void admit(sessionID, now() + DEADLINE_MS).catch((error) => {
      diagnostic("THALAMUS_ADMISSION_FAILED", "admission", undefined, error.code);
    });
  }

  async function gate(hook, marker, prepare, transform) {
    const deadline = now() + DEADLINE_MS;
    try {
      const { sessionID, payload } = prepare();
      await admit(sessionID, deadline);
      const reply = await exchange(settings, "/bridge/v2/hook", {
        ...envelope(sessionID), hook, payload,
      }, deadline, now);
      if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
      if (transform) await transform(sessionID, sessions.get(sessionID));
    } catch (cause) {
      // Without a validated history result from Magic Context, a failed dispatch check must refuse.
      const error = failure(marker);
      error.retryable = true;
      error.reason = cause?.code === "deadline" ? "deadline" : "refused";
      throw error;
    }
  }

  async function drain() {
    active = true;
    try {
      while (queue.length) {
        const item = queue.shift();
        const deadline = now() + DEADLINE_MS;
        try {
          await admit(item.request.session_id, deadline);
          const reply = await exchange(settings, "/bridge/v2/observe", {
            ...item.request, loss: { overflow, failed },
          }, deadline, now);
          if (reply.accepted !== true) throw failure("invalid_reply");
        } catch (error) {
          failed++;
          diagnostic("THALAMUS_OBSERVE_FAILED", item.request.hook, item.request.sequence, error.code);
        } finally {
          item.after?.();
        }
      }
    } finally {
      active = false;
      for (const resolve of waiters.splice(0)) resolve();
    }
  }

  function observe(hook, sessionID, payload, after) {
    const seq = ++sequence;
    try {
      identity(sessionID);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_UNROUTABLE", hook, seq, "invalid_identity");
      after?.();
      return;
    }
    if (queue.length >= QUEUE_CAPACITY) {
      overflow++;
      diagnostic("THALAMUS_OBSERVE_OVERFLOW", hook, seq, "queue_capacity");
      after?.();
      return;
    }
    try {
      // Snapshot before returning to OpenCode; the host may mutate its output afterwards.
      const request = JSON.parse(encode({ ...envelope(sessionID), hook, payload, sequence: seq }));
      queue.push({ request, after });
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", hook, seq, "invalid_payload");
      after?.();
      return;
    }
    if (!active) void drain();
  }

  const hooks = {
    event(input) {
      const event = input?.event;
      const sessionID = eventSession(event);
      if (event?.type === "session.created") startAdmission(sessionID);
      const after = event?.type === "session.deleted" ? () => sessions.delete(sessionID) : undefined;
      observe("event", sessionID, { event }, after);
    },
    "chat.message"(input, output) {
      startAdmission(input?.sessionID);
      observe("chat.message", input?.sessionID, { input, output });
    },
    "experimental.chat.messages.transform"(_input, output) {
      return gate("experimental.chat.messages.transform", "THALAMUS_MODEL_SEND_REFUSED", () => {
        const messages = output?.messages;
        if (!Array.isArray(messages) || !messages.length) throw failure("invalid_identity");
        const sessionID = identity(messages[0]?.info?.sessionID);
        const messageIDs = messages.map((message) => {
          if (identity(message?.info?.sessionID) !== sessionID) throw failure("invalid_identity");
          return identity(message?.info?.id);
        });
        // The module receives only dispatch IDs/counts; Magic Context's adapter transforms history.
        return { sessionID, payload: { message_ids: messageIDs, message_count: messages.length } };
      }, async (sessionID, state) => {
        if (!state.lane) return;
        try {
          const result = await state.lane.transform({ session: sessionID, messages: output.messages, kind: state.firstStep ? "bootstrap" : "ordinary" });
          output.messages = result.view;
          state.firstStep = false;
          observe("event", sessionID, { magic_context: { last_failure: result.lastFailure } });
        } catch (error) {
          observe("event", sessionID, { magic_context: { last_failure: "magic_context_step_refused" } });
          throw error;
        }
      });
    },
    "tool.execute.before"(input, output) {
      return gate("tool.execute.before", "THALAMUS_TOOL_REFUSED", () => {
        if (!output?.args || typeof output.args !== "object" || Array.isArray(output.args)) {
          throw failure("invalid_payload");
        }
        return {
          sessionID: identity(input?.sessionID),
          payload: { tool: identity(input?.tool), call_id: identity(input?.callID), args: output.args },
        };
      });
    },
    "tool.execute.after"(input, output) {
      observe("tool.execute.after", input?.sessionID, { input, output });
    },
  };

  return {
    hooks,
    idle: () => active ? new Promise((resolve) => waiters.push(resolve)) : Promise.resolve(),
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size }),
  };
}
