import { randomUUID } from "node:crypto";
import { DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION, encode, exchange, failure, within } from "./transport.mjs";

export const QUEUE_CAPACITY = 64;
export const SESSION_CAPACITY = 128;
export const NOTICE_COMMAND = "thalamus-notice";
export const NOTICE_TYPE = "thalamus-notice";
export const MODEL_REFUSED = "THALAMUS_MODEL_SEND_REFUSED";
export const TOOL_REFUSED = "THALAMUS_TOOL_REFUSED";
export const NOTICE_REFUSED = "THALAMUS_NOTICE_REFUSED";
export const OBSERVED_EVENTS = Object.freeze([
  "session_start", "message_end", "turn_end", "agent_settled", "tool_result", "session_shutdown",
]);

const DELIVERY_ID = /^[A-Za-z0-9._:-]{1,128}$/;

export function capabilities({ nativeTools = false } = {}) {
  return {
    model_send_gate: true,
    dispatch_fence: true,
    tool_gate: true,
    observe_hooks: OBSERVED_EVENTS.map((name) => `pi.${name}`),
    native_tools: nativeTools,
  };
}

function identity(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) throw failure("invalid_identity");
  return value;
}

// Diagnostics carry only the bridge's own fixed codes, never an exception message, which could
// quote history, arguments or text supplied by the module.
function reasonOf(cause) {
  return typeof cause?.code === "string" && /^[a-z_]{1,48}$/.test(cause.code) ? cause.code : "exception";
}

function text(value) {
  return typeof value === "string" ? value : null;
}

export function createBridge({
  settings,
  nativeTools,
  now = () => performance.now(),
  report = (entry) => { process.stderr.write(JSON.stringify(entry) + "\n"); },
} = {}) {
  const sessions = new Map();
  const queue = [];
  const waiters = [];
  let host;
  let active = false;
  let sequence = 0;
  let overflow = 0;
  let failed = 0;
  let nativeReady = false;
  let nativeStart = null;
  let allowedStep = null;

  function envelope(sessionID) {
    return { protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: identity(sessionID) };
  }

  function diagnostic(code, hook, seq, reason) {
    try {
      report({ code, hook, sequence: seq, reason, loss: { overflow, failed } });
    } catch {
      // A broken report sink must not change whether a refusal reaches Pi.
    }
  }

  function refused(code, hook, cause) {
    diagnostic(code, hook, undefined, reasonOf(cause));
  }

  function startNativeTools() {
    if (!nativeTools) return Promise.resolve();
    nativeStart ??= Promise.resolve()
      .then(() => nativeTools({ pi: host, settings, now, admit: (sessionID) => admit(sessionID, now() + DEADLINE_MS) }))
      .then((ready) => { nativeReady = ready === true; }, () => {
        diagnostic("THALAMUS_NATIVE_TOOLS_FAILED", "catalog", undefined, "catalog_unavailable");
      });
    return nativeStart;
  }

  async function admission(sessionID, state) {
    await startNativeTools();
    const reply = await exchange(settings, "/bridge/v2/admit", {
      ...envelope(sessionID),
      plugin_version: PLUGIN_VERSION,
      pi_version: settings.version,
      capabilities: capabilities({ nativeTools: nativeReady }),
    }, now() + DEADLINE_MS, now);
    if (reply.decision !== "allow") {
      throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
    }
    state.admitted = true;
  }

  async function admit(sessionID, deadline) {
    identity(sessionID);
    if (!settings) throw failure("invalid_launch_settings");
    let state = sessions.get(sessionID);
    if (!state) {
      if (sessions.size >= SESSION_CAPACITY) throw failure("session_capacity");
      state = { admitted: false, pending: null };
      sessions.set(sessionID, state);
    }
    if (!state.admitted) {
      state.pending ??= admission(sessionID, state).finally(() => { state.pending = null; });
      await within(state.pending, deadline, now);
    }
    return state;
  }

  function startAdmission(sessionID) {
    void admit(sessionID, now() + DEADLINE_MS).catch((error) => {
      diagnostic("THALAMUS_ADMISSION_FAILED", "admission", undefined, reasonOf(error));
    });
  }

  function release(sessionID) {
    sessions.delete(sessionID);
    if (allowedStep?.sessionID === sessionID) allowedStep = null;
  }

  async function hook(sessionID, name, payload, deadline) {
    const reply = await exchange(settings, "/bridge/v2/hook", { ...envelope(sessionID), hook: name, payload }, deadline, now);
    if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
  }

  async function contextGate(event, ctx) {
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const deadline = now() + DEADLINE_MS;
    const messages = event?.messages;
    if (!Array.isArray(messages)) throw failure("invalid_payload");
    const leaf = text(ctx.sessionManager.getLeafId());
    await admit(sessionID, deadline);
    const stepID = randomUUID();
    await hook(sessionID, "pi.context", { step_id: stepID, leaf_id: leaf, message_count: messages.length }, deadline);
    allowedStep = { sessionID, stepID };
  }

  async function dispatchGate(event, ctx) {
    const step = allowedStep;
    allowedStep = null;
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const stepID = step && step.sessionID === sessionID ? step.stepID : null;
    if (stepID === null) throw failure("no_recorded_allow");
    const deadline = now() + DEADLINE_MS;
    const model = ctx.model;
    await hook(sessionID, "pi.before_provider_request", {
      step_id: stepID, provider: text(model?.provider), api: text(model?.api), model: text(model?.id),
    }, deadline);
  }

  async function toolGate(event, ctx) {
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const deadline = now() + DEADLINE_MS;
    const args = event?.input;
    if (!args || typeof args !== "object" || Array.isArray(args)) throw failure("invalid_payload");
    const payload = { tool: identity(event.toolName), call_id: identity(event.toolCallId), args };
    await admit(sessionID, deadline);
    await hook(sessionID, "pi.tool_call", payload, deadline);
  }

  async function fetchNotice(args, ctx) {
    const deliveryID = typeof args === "string" ? args.trim() : "";
    if (!DELIVERY_ID.test(deliveryID)) throw failure("invalid_identity");
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const deadline = now() + DEADLINE_MS;
    await admit(sessionID, deadline);
    const reply = await exchange(settings, "/bridge/v2/notice", {
      ...envelope(sessionID), delivery_id: deliveryID,
    }, deadline, now);
    if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
    const notice = reply.notice;
    if (notice?.delivery_id !== deliveryID || typeof notice.content !== "string" || notice.content === "") {
      throw failure("invalid_reply");
    }
    return { deliveryID, content: notice.content };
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
          diagnostic("THALAMUS_OBSERVE_FAILED", item.request.hook, item.request.sequence, reasonOf(error));
        } finally {
          item.after?.();
        }
      }
    } finally {
      active = false;
      for (const resolve of waiters.splice(0)) resolve();
    }
  }

  function observe(name, sessionID, payload, after) {
    const seq = ++sequence;
    try {
      identity(sessionID);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_UNROUTABLE", name, seq, "invalid_identity");
      after?.();
      return;
    }
    if (queue.length >= QUEUE_CAPACITY) {
      overflow++;
      diagnostic("THALAMUS_OBSERVE_OVERFLOW", name, seq, "queue_capacity");
      after?.();
      return;
    }
    try {
      const request = JSON.parse(encode({ ...envelope(sessionID), hook: name, payload, sequence: seq }));
      queue.push({ request, after });
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", name, seq, "invalid_payload");
      after?.();
      return;
    }
    if (!active) void drain();
  }

  function observer(name) {
    return (event, ctx) => {
      let sessionID;
      try { sessionID = ctx.sessionManager.getSessionId(); } catch { sessionID = undefined; }
      if (name === "session_start" && typeof sessionID === "string") startAdmission(sessionID);
      observe(`pi.${name}`, sessionID, { event }, name === "session_shutdown" ? () => release(sessionID) : undefined);
      return undefined;
    };
  }

  const handlers = {
    async context(event, ctx) {
      allowedStep = null;
      try {
        await contextGate(event, ctx);
      } catch (cause) {
        try { ctx.abort(); } finally { refused(MODEL_REFUSED, "pi.context", cause); }
      }
      return undefined;
    },
    async before_provider_request(event, ctx) {
      try {
        await dispatchGate(event, ctx);
      } catch (cause) {
        try { ctx.abort(); } finally { refused(MODEL_REFUSED, "pi.before_provider_request", cause); }
      }
      return undefined;
    },
    async tool_call(event, ctx) {
      try {
        await toolGate(event, ctx);
        return undefined;
      } catch (cause) {
        refused(TOOL_REFUSED, "pi.tool_call", cause);
        return { block: true, reason: TOOL_REFUSED };
      }
    },
    async notice(args, ctx) {
      let notice;
      try {
        notice = await fetchNotice(args, ctx);
      } catch (cause) {
        refused(NOTICE_REFUSED, "notice", cause);
        throw failure(NOTICE_REFUSED);
      }
      host.sendMessage(
        { customType: NOTICE_TYPE, content: notice.content, display: false, details: { delivery_id: notice.deliveryID } },
        { deliverAs: "steer", triggerTurn: true },
      );
    },
  };
  for (const name of OBSERVED_EVENTS) handlers[name] = observer(name);

  return {
    handlers,
    register(pi) {
      host = pi;
      pi.on("context", handlers.context);
      pi.on("before_provider_request", handlers.before_provider_request);
      pi.on("tool_call", handlers.tool_call);
      for (const name of OBSERVED_EVENTS) pi.on(name, handlers[name]);
      pi.registerCommand(NOTICE_COMMAND, {
        description: "Thalamus: add the module's notice for one delivery id",
        handler: handlers.notice,
      });
    },
    async idle() {
      if (active) await new Promise((resolve) => waiters.push(resolve));
    },
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size, native_ready: nativeReady }),
  };
}
