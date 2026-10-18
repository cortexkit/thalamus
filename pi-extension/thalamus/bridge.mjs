import { randomUUID } from "node:crypto";
import { DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION, encode, exchange, failure, within } from "./transport.mjs";

export const QUEUE_CAPACITY = 64;
export const SESSION_CAPACITY = 128;
export const NOTICE_COMMAND = "thalamus-notice";
export const NOTICE_TYPE = "thalamus-notice";
export const MODEL_REFUSED = "THALAMUS_MODEL_SEND_REFUSED";
export const TOOL_REFUSED = "THALAMUS_TOOL_REFUSED";
export const NOTICE_REFUSED = "THALAMUS_NOTICE_REFUSED";
// Outer watchdog for one Magic Context pass; Magic Context's own step budget is shorter.
export const MAGIC_CONTEXT_WATCHDOG_MS = 30_000;
export const OBSERVED_EVENTS = Object.freeze([
  "session_start", "message_end", "turn_end", "agent_settled", "tool_result", "session_shutdown",
]);

const DELIVERY_ID = /^[A-Za-z0-9._:-]{1,128}$/;

export function capabilities({ nativeTools = false, compactionVeto = false } = {}) {
  return {
    model_send_gate: true,
    dispatch_fence: true,
    tool_gate: true,
    observe_hooks: OBSERVED_EVENTS.map((name) => `pi.${name}`),
    history_transform: false,
    magic_context: false,
    native_tools: nativeTools,
    compaction_veto: compactionVeto,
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
  magicContextOwnsHistory = false,
  loadMagicContext,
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
  // The model step whose `context` pass the module allowed. The next `before_provider_request`
  // consumes it, so one allow can never authorize a second request.
  let allowedStep = null;
  // Preparation belongs to one agent run, which can contain several tool-loop model steps.
  // A failed new preparation must never reuse the preceding run's successful one.
  let preparedRun = null;
  let activeSession = null;
  const deletionTasks = new Set();

  // Pi has no native deletion event. Only an explicit, permanent deletion signal
  // may use this seam; shutdown and switching sessions must preserve resumable state.
  function sessionDeleted(sessionID) {
    const state = sessions.get(sessionID);
    if (!state || state.deleting) return;
    state.deleting = true;
    sessions.delete(sessionID);
    const task = (async () => {
      try { await state.pending; } catch { /* Failed admission has no MC binding. */ }
      const lane = state.lane;
      if (!lane) return;
      try {
        await lane.onSessionDeleted(sessionID);
      } catch {
        diagnostic("THALAMUS_MC_DELETE_FAILED", "pi.session_deleted", undefined, "delete_failed");
      } finally {
        try { await lane.dispose?.(); } catch {
          diagnostic("THALAMUS_MC_DISPOSE_FAILED", "pi.session_deleted", undefined, "dispose_failed");
        }
      }
    })();
    deletionTasks.add(task);
    void task.finally(() => deletionTasks.delete(task));
  }

  function envelope(sessionID) {
    return { protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: identity(sessionID) };
  }

  function diagnostic(code, hook, seq, reason) {
    try {
      report({ code, hook, sequence: seq, reason, loss: { overflow, failed } });
    } catch {
      // A broken report sink must not turn a refusal into an exception that Pi ignores.
    }
  }

  function refused(code, hook, cause) {
    diagnostic(code, hook, undefined, reasonOf(cause));
  }

  // The native-tool lane is off unless a lane is supplied; when supplied it must be ready before
  // admission so the module can require the `native_tools` capability.
  function startNativeTools() {
    if (!nativeTools) return Promise.resolve();
    nativeStart ??= Promise.resolve()
      .then(() => nativeTools({ pi: host, settings, now, admit: (sessionID) => admit(sessionID, now() + DEADLINE_MS) }))
      .then((ready) => { nativeReady = ready === true; }, () => {
        diagnostic("THALAMUS_NATIVE_TOOLS_FAILED", "catalog", undefined, "catalog_unavailable");
      });
    return nativeStart;
  }

  async function prepareMagicContext(sessionID, state, binding) {
    if (binding?.enabled !== true || binding.session !== sessionID || binding.harness !== "pi") {
      throw failure("invalid_reply");
    }
    let lane;
    let reason = null;
    if (typeof loadMagicContext !== "function") {
      reason = "magic_context_adapter_unavailable";
    } else if (!magicContextOwnsHistory) {
      // Without the launch's ownership flag Pi's own compaction is not cancelled, and it would
      // write the session's history outside Magic Context's single journal owner.
      reason = "magic_context_history_not_owned";
    } else {
      try {
        lane = await loadMagicContext(binding);
        if (typeof lane?.transform !== "function") throw failure("magic_context_adapter_unavailable");
      } catch {
        reason = "magic_context_adapter_unavailable";
      }
    }
    try {
      const ready = await exchange(settings, "/bridge/v2/magic-context/ready", {
        ...envelope(sessionID), ready: reason === null, last_failure: reason,
      }, now() + DEADLINE_MS, now);
      if (reason || ready.decision !== "allow") throw failure("magic_context_not_ready");
      state.lane = lane;
    } finally {
      if (lane && state.lane !== lane) {
        try {
          await lane.dispose?.();
        } catch {
          diagnostic("THALAMUS_MC_DISPOSE_FAILED", "magic_context", undefined, "dispose_failed");
        }
      }
    }
  }

  async function admission(sessionID, state) {
    await startNativeTools();
    const reply = await exchange(settings, "/bridge/v2/admit", {
      ...envelope(sessionID),
      plugin_version: PLUGIN_VERSION,
      pi_version: settings.version,
      capabilities: capabilities({ nativeTools: nativeReady, compactionVeto: magicContextOwnsHistory }),
    }, now() + DEADLINE_MS, now);
    if (reply.decision === "prepare") {
      await prepareMagicContext(sessionID, state, reply.magic_context);
    } else if (reply.decision !== "allow" || reply.magic_context !== null) {
      throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
    }
    state.admitted = true;
  }

  // Single-flight per session. A gate joins an admission in flight but never treats it as
  // permission, and a failed attempt is not cached: a later hook tries again.
  async function admit(sessionID, deadline) {
    identity(sessionID);
    if (!settings) throw failure("invalid_launch_settings");
    let state = sessions.get(sessionID);
    if (!state) {
      if (sessions.size >= SESSION_CAPACITY) throw failure("session_capacity");
      state = { admitted: false, pending: null, lane: null };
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

  // A finished assistant message tells the Magic Context lane how the step's provider response
  // ended. This runs after the request was sent, so a failure here is only reported.
  function completeStep(sessionID, message) {
    try {
      sessions.get(sessionID)?.lane?.complete?.(sessionID, message);
    } catch {
      diagnostic("THALAMUS_MC_COMPLETE_FAILED", "pi.message_end", undefined, "complete_failed");
    }
  }

  function release(sessionID) {
    if (preparedRun?.sessionID === sessionID) preparedRun = null;
    const state = sessions.get(sessionID);
    sessions.delete(sessionID);
    void Promise.resolve().then(() => state?.lane?.dispose?.()).catch(() => {
      diagnostic("THALAMUS_MC_DISPOSE_FAILED", "pi.session_shutdown", undefined, "dispose_failed");
    });
  }

  async function hook(sessionID, name, payload, deadline) {
    const reply = await exchange(settings, "/bridge/v2/hook", { ...envelope(sessionID), hook: name, payload }, deadline, now);
    if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
  }

  async function preparePrompt(event, ctx) {
    if (!magicContextOwnsHistory) return;
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const deadline = now() + DEADLINE_MS;
    const state = await admit(sessionID, deadline);
    if (!state.lane) return;
    activeSession = sessionID;
    const result = await within(
      Promise.resolve().then(() => state.lane.prepareSystemPrompt(sessionID, event, ctx)), deadline, now,
    );
    preparedRun = { sessionID };
    return result;
  }

  async function contextGate(event, ctx) {
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const deadline = now() + DEADLINE_MS;
    const messages = event?.messages;
    if (!Array.isArray(messages)) throw failure("invalid_payload");
    // Pi's context messages carry no ids, so the session's leaf entry id (sent as `leaf_id`) tells
    // the module which history this step was built from.
    const leaf = text(ctx.sessionManager.getLeafId());
    const state = await admit(sessionID, deadline);
    const stepID = randomUUID();
    await hook(sessionID, "pi.context", { step_id: stepID, leaf_id: leaf, message_count: messages.length }, deadline);
    let result;
    if (state.lane) {
      const view = await within(
        Promise.resolve().then(() => state.lane.transform({ session: sessionID, messages, ctx })),
        now() + MAGIC_CONTEXT_WATCHDOG_MS, now,
      );
      if (!Array.isArray(view?.messages)) throw failure("magic_context_invalid_view");
      result = { messages: view.messages };
    }
    allowedStep = { sessionID, stepID, prepared: preparedRun };
    return result;
  }

  async function dispatchGate(event, ctx) {
    const step = allowedStep;
    allowedStep = null;
    const sessionID = identity(ctx.sessionManager.getSessionId());
    const stepID = step && step.sessionID === sessionID ? step.stepID : null;
    if (stepID === null) throw failure("no_recorded_allow");
    const deadline = now() + DEADLINE_MS;
    const state = await admit(sessionID, deadline);
    if (state.lane) {
      if (!step.prepared || step.prepared !== preparedRun || step.prepared.sessionID !== sessionID) {
        throw failure("system_prompt_not_prepared");
      }
      await within(
        Promise.resolve().then(() => state.lane.checkSystemPrompt(sessionID, event?.payload, ctx)), deadline, now,
      );
    }
    const model = ctx.model;
    await hook(sessionID, "pi.before_provider_request", {
      step_id: stepID, provider: text(model?.provider), api: text(model?.api), model: text(model?.id),
    }, deadline);
    // The awaited checkSystemPrompt above refuses sends; dispatched below only does bookkeeping.
    try {
      state.lane?.dispatched?.(sessionID, event?.payload, ctx);
    } catch {
      diagnostic("THALAMUS_MC_DISPATCH_FAILED", "pi.before_provider_request", undefined, "dispatch_observation_failed");
    }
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
      // Snapshot now: Pi reuses and mutates its event objects after the handler returns.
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
    // Pi awaits every handler in turn, so an observer returns at once and leaves the network to
    // the queue. It returns nothing: a returned value from `message_end` or `tool_result` would
    // replace the host's message or tool result.
    return (event, ctx) => {
      let sessionID;
      try {
        sessionID = ctx.sessionManager.getSessionId();
      } catch {
        sessionID = undefined;
      }
      if (name === "session_start" && typeof sessionID === "string") startAdmission(sessionID);
      if (name === "session_start") activeSession = sessionID;
      if (name === "agent_settled") preparedRun = null;
      if (name === "message_end") completeStep(sessionID, event?.message);
      observe(`pi.${name}`, sessionID, { event }, name === "session_shutdown" ? () => release(sessionID) : undefined);
      return undefined;
    };
  }

  // Pi catches an exception from `context` and `before_provider_request` handlers and sends the
  // request anyway; only `ctx.abort()` stops it. So each fence turns every failure, including its
  // own unexpected exception, into an abort and never lets an exception escape.
  const handlers = {
    async before_agent_start(event, ctx) {
      preparedRun = null;
      allowedStep = null;
      try {
        return await preparePrompt(event, ctx);
      } catch (cause) {
        try { ctx.abort(); } finally { refused(MODEL_REFUSED, "pi.before_agent_start", cause); }
        return undefined;
      }
    },
    async session_switch(_event, ctx) {
      const incoming = ctx.sessionManager.getSessionId();
      const outgoing = activeSession;
      activeSession = incoming;
      preparedRun = null;
      allowedStep = null;
      if (outgoing && outgoing !== incoming) {
        try {
          const state = sessions.get(outgoing);
          await state?.pending;
          await within(Promise.resolve().then(() => state?.lane?.clearSystemPrompt(outgoing)), now() + DEADLINE_MS, now);
        } catch {
          diagnostic("THALAMUS_MC_CLEAR_FAILED", "pi.session_switch", undefined, "clear_failed");
        }
      }
    },
    async context(event, ctx) {
      allowedStep = null;
      try {
        return await contextGate(event, ctx);
      } catch (cause) {
        try { ctx.abort(); } finally { refused(MODEL_REFUSED, "pi.context", cause); }
        return undefined;
      }
    },
    async before_provider_request(event, ctx) {
      try {
        await dispatchGate(event, ctx);
      } catch (cause) {
        try { ctx.abort(); } finally { refused(MODEL_REFUSED, "pi.before_provider_request", cause); }
      }
      // Return undefined so Pi keeps the provider payload; any other value would replace it.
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
    // Registered only while Magic Context owns history: Pi's summary would replace history
    // outside Magic Context's record.
    session_before_compact() {
      return { cancel: true };
    },
    async notice(args, ctx) {
      let notice;
      try {
        notice = await fetchNotice(args, ctx);
      } catch (cause) {
        refused(NOTICE_REFUSED, "notice", cause);
        // Pi reports a command's exception as an `extension_error` RPC event, which is how the
        // runner learns that no notice row was added for this delivery.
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
    sessionDeleted,
    register(pi) {
      host = pi;
      pi.on("before_agent_start", handlers.before_agent_start);
      pi.on("session_switch", handlers.session_switch);
      pi.on("context", handlers.context);
      pi.on("before_provider_request", handlers.before_provider_request);
      pi.on("tool_call", handlers.tool_call);
      if (magicContextOwnsHistory) pi.on("session_before_compact", handlers.session_before_compact);
      for (const name of OBSERVED_EVENTS) pi.on(name, handlers[name]);
      pi.registerCommand(NOTICE_COMMAND, {
        description: "Thalamus: add the module's notice for one delivery id",
        handler: handlers.notice,
      });
    },
    async idle() {
      if (active) await new Promise((resolve) => waiters.push(resolve));
      await Promise.all([...deletionTasks]);
    },
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size, native_ready: nativeReady }),
  };
}
