import { randomUUID } from "node:crypto";
import { loadPinnedAdapter, magicContextLane, mcFailureCode } from "./magic-context.mjs";
import { createMaterialTracker, requestMaterial, sideRequest } from "./mc-material.mjs";
import { resolvedModel } from "./mc-host-facts.mjs";
import { MC_CONSUMES_UNOBSERVED_TOOLS } from "./mc-marker.mjs";
import { nativeTools } from "./native-tools.mjs";
import { createHistorianExecutor, createHistorianHost, historianConfig } from "./historian.mjs";
import { createDreamerLane } from "./dreamer.mjs";
import { createShim } from "./shim/index.mjs";
import {
  CAPABILITIES, DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION,
  encode, exchange, failure, settingsFromEnv, within,
} from "./transport.mjs";

export const QUEUE_CAPACITY = 64;
export const SESSION_CAPACITY = 128;
export const USER_ADMISSION_WAIT_MS = 15_000;

function identity(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) {
    throw failure("invalid_identity");
  }
  return value;
}

export function eventSession(event) {
  const props = event?.properties;
  return typeof event?.type === "string" && event.type.startsWith("session.") && props?.info?.id
    ? props.info.id
    : props?.sessionID ?? props?.info?.sessionID ?? props?.part?.sessionID;
}

// `user` switches the bridge into user-OpenCode mode (see user-bridge.mjs): no
// launch credential exists, each enrolled session is admitted through
// `user.admit` and its Magic Context lane uses the session token it returns.
// Without `user`, the bridge behaves as in a module-launched OpenCode server.
export function createBridge({ env = process.env, openCodeClient, directory, dreamer: dreamerEnabled = false, now = () => performance.now(), loadMagicContext = loadPinnedAdapter,
  consumesUnobservedTools = MC_CONSUMES_UNOBSERVED_TOOLS, user = null, report = (entry) => {
  process.stderr.write(JSON.stringify(entry) + "\n");
} } = {}) {
  let settings;
  // User mode never looks for the launch token pipe or its environment.
  if (!user) try {
    settings = settingsFromEnv(env);
  } catch {
    // Keep hooks installed: OpenCode can otherwise continue without model-send protection after a loader error.
  }
  // Magic Context owns the history of every session that reaches these hooks
  // in user mode: user.mjs passes only enrolled sessions through.
  const mcOwnsHistory = Boolean(user || env.THALAMUS_MAGIC_CONTEXT_HOST_RUNNER);
  const sessions = new Map();
  const queue = [];
  const waiters = [];
  let active = false;
  let sequence = 0;
  let overflow = 0;
  let failed = 0;
  let nativeReady = false;
  const historian = createHistorianExecutor({ client: openCodeClient, directory });
  const historianInstance = randomUUID();
  const material = createMaterialTracker();
  const dreamer = createDreamerLane({ enabled: dreamerEnabled, client: openCodeClient, directory });
  const shim = createShim({ now, report });
  const factTasks = new Set();
  function hostFact(sessionID, operation) {
    const task = Promise.resolve().then(async () => {
      const state = sessions.get(sessionID);
      try { await state?.pending; } catch { return; }
      if (state?.lane) await operation(state.lane.facts, state.lane);
    }).catch(() => diagnostic("THALAMUS_MC_HOST_FACT_FAILED", "host-fact", undefined, "observation_failed"));
    factTasks.add(task);
    void task.finally(() => factTasks.delete(task));
    return task;
  }

  function envelope(sessionID) {
    return { protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: identity(sessionID) };
  }

  function diagnostic(code, hook, seq, reason) {
    report({ code, hook, sequence: seq, reason, loss: { overflow, failed } });
  }

  function sessionDeleted(sessionID) {
    const state = sessions.get(sessionID);
    if (!state || state.deleting) return;
    state.deleting = true;
    sessions.delete(sessionID);
    material.forget(sessionID);
    void state.historian?.stop();
    void state.dreamer?.stop();
    const task = (async () => {
      try { await state.pending; } catch { /* Failed admission has no MC binding. */ }
      const lane = state.lane;
      if (!lane) return;
      try {
        await lane.onSessionDeleted(sessionID);
      } catch {
        diagnostic("THALAMUS_MC_DELETE_FAILED", "session.deleted", undefined, "delete_failed");
      } finally {
        try { await lane.dispose(); } catch {
          diagnostic("THALAMUS_MC_DISPOSE_FAILED", "session.deleted", undefined, "dispose_failed");
        }
      }
    })();
    factTasks.add(task);
    void task.finally(() => factTasks.delete(task));
  }

  function refusal(hook, marker, cause, reason = cause?.code === "deadline" ? "deadline" : "refused") {
    const error = failure(marker);
    error.retryable = true;
    error.reason = reason;
    if (user) {
      // User-mode errors expose only machine-readable cause codes.
      error.detail = mcFailureCode(cause, "refused");
      error.message = `${marker}: ${error.detail}`;
      diagnostic("THALAMUS_USER_BRIDGE_REFUSED", hook, undefined, error.detail);
    }
    return error;
  }

  async function managedSystem(sessionID, input, output) {
    const hook = output?.ready ? "experimental.chat.system.transform" : "experimental.chat.messages.transform";
    const deadline = now() + DEADLINE_MS;
    try {
      const state = sessions.get(sessionID);
      try {
        await within(Promise.resolve(state?.pending), deadline, now);
      } catch (cause) {
        throw failure(cause?.code === "deadline" ? "deadline" : "admission_failed");
      }
      const lane = state?.lane;
      if (!lane || sessions.get(sessionID) !== state) throw failure("admission_failed");
      if (!Array.isArray(output?.system)) throw failure("system_missing");
      // Keep late results and a retired lane from rewriting OpenCode's array.
      const managed = { system: [...output.system] };
      await lane.facts.system(input, managed, { deadline, now });
      if (sessions.get(sessionID) !== state || state.lane !== lane) throw failure("admission_failed");
      output.system.splice(0, output.system.length, ...managed.system);
      if (!material.managed(sessionID, output)) throw failure("system_missing");
    } catch (cause) {
      const reason = ["accepted_false", "system_missing", "admission_failed", "deadline"].includes(cause?.code) ? cause.code : "threw";
      diagnostic("THALAMUS_MODEL_SEND_REFUSED", hook, undefined, reason);
      throw refusal(hook, "THALAMUS_MODEL_SEND_REFUSED", failure(reason), reason);
    }
  }

  // A restarted module (new instance in its endpoint file) no longer knows
  // this session's token or lane, so the session is admitted again from scratch.
  function retire(state) {
    const { lane, historian: host } = state;
    state.admitted = false;
    state.lane = null;
    state.historian = null;
    void host?.stop();
    void Promise.resolve().then(() => lane?.dispose()).catch(() => {
      diagnostic("THALAMUS_MC_DISPOSE_FAILED", "readmission", undefined, "dispose_failed");
    });
  }

  async function admit(sessionID, deadline) {
    identity(sessionID);
    if (!settings && !user) throw failure("invalid_launch_settings");
    let state = sessions.get(sessionID);
    if (!state) {
      if (sessions.size >= SESSION_CAPACITY) throw failure("session_capacity");
      state = { admitted: false, pending: null, lane: null, firstStep: true };
      sessions.set(sessionID, state);
    }
    if (user) {
      // Synchronous file read; throws (refusing the step) when the module's
      // endpoint file is missing or unusable.
      const instance = user.instance();
      if (state.admitted && state.instance !== instance && !state.pending) retire(state);
    }
    if (state.admitted) return;
    if (!state.pending) {
      state.pending = (async () => {
        // The credential every later request of this session carries: the
        // launch token, or in user mode the session token from admission.
        let link = settings;
        let reply;
        if (user) {
          const admitted = await user.admit(sessionID);
          link = admitted.settings;
          state.instance = admitted.instance;
          // A bridged user session always has a Magic Context binding and a historian.
          reply = { decision: "prepare", magic_context: admitted.binding, historian: true };
        } else {
          reply = await exchange(settings, "/bridge/v2/admit", {
            ...envelope(sessionID), plugin_version: PLUGIN_VERSION,
             opencode_version: settings.version, capabilities: { ...CAPABILITIES, ...(nativeReady ? { native_tools: true } : {}), ...(historian.capable ? { historian_host: true } : {}), ...(dreamer.capable ? { dreamer_host: true } : {}) },
          }, now() + DEADLINE_MS, now);
          // The runner owns this session's history: model steps go through the shim.
          state.runnerManaged = reply.runner_managed === true;
        }
        if (reply.decision === "prepare") {
          state.managed = true;
          const binding = reply.magic_context;
          if (binding?.enabled !== true || binding.session !== sessionID || binding.harness !== "opencode") throw failure("invalid_reply");
          let lane;
          let reason = null;
          let versionMismatch;
          try {
            lane = magicContextLane(await loadMagicContext(binding, { openCodeClient, settings: link }), { now, openCodeClient, report, consumesUnobservedTools });
          } catch (error) {
            if (error?.code === "store_version_mismatch" && Number.isSafeInteger(error.found) && error.found >= 0 && Number.isSafeInteger(error.expected) && error.expected >= 0) {
              reason = "store_version_mismatch";
              versionMismatch = { found: error.found, expected: error.expected };
            } else reason = mcFailureCode(error, "magic_context_adapter_unavailable");
          }
          try {
            const ready = await exchange(link, "/bridge/v2/magic-context/ready", {
              ...envelope(sessionID), ready: reason === null, last_failure: reason, version_mismatch: versionMismatch,
            }, now() + DEADLINE_MS, now);
            if (reason || ready.decision !== "allow") throw failure(reason === "store_version_mismatch" ? reason : "magic_context_not_ready");
            state.lane = lane;
            state.directory = binding.project_root;
          } finally {
            if (lane && state.lane !== lane) await lane.dispose();
          }
        } else if (reply.decision !== "allow" || reply.magic_context !== null) {
          throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
        }
        state.admitted = true;
        if (reply.historian === true && historian.capable && !state.historian) {
          const executor = createHistorianExecutor({ client: openCodeClient, directory: state.directory, children: historian.children, onChild: user?.markChild });
          state.historian = createHistorianHost({ executor, send: async (event) => {
            const result = await exchange(link, "/bridge/v2/historian/check-in", { ...envelope(sessionID), host_instance: historianInstance, event }, now() + 15_000, now);
            return result.command;
          } });
          state.historian.start();
        }
        if (reply.dreamer === true && dreamer.capable && !state.dreamer) {
          state.dreamer = dreamer.host((path, body) => exchange(link, path, { ...envelope(sessionID), ...body }, now() + 15_000, now));
          state.dreamer.start();
        }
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
    // In user mode the first step usually starts admission itself, which also
    // loads Magic Context's adapter, so it waits longer than one exchange.
    const deadline = now() + (user ? USER_ADMISSION_WAIT_MS : DEADLINE_MS);
    try {
      const { sessionID, payload } = prepare();
      await admit(sessionID, deadline);
      // In user mode (a user-started OpenCode server, see user-bridge.mjs) the
      // module serves only Magic Context's relay, so there is no per-hook
      // /bridge/v2/hook dispatch check to ask.
      // A runner-managed model step skips this check: the shim's step route is the
      // same session-fenced check, and sending every message id here would cost
      // bytes in proportion to the whole history on every step.
      const shimStep = hook === "experimental.chat.messages.transform" && sessions.get(sessionID)?.runnerManaged;
      if (!user && !shimStep) {
        const reply = await exchange(settings, "/bridge/v2/hook", {
          ...envelope(sessionID), hook, payload,
        }, deadline, now);
        if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
      }
      if (transform) await transform(sessionID, sessions.get(sessionID));
    } catch (cause) {
      // Without a validated history result from Magic Context, a failed dispatch check must refuse.
      if (cause?.code === marker) throw cause;
      throw refusal(hook, marker, cause);
    }
  }

  async function drain() {
    active = true;
    try {
      while (queue.length) {
        const item = queue.shift();
        const deadline = now() + DEADLINE_MS;
        try {
          // A repeated deletion must not recreate an admission and a fresh MC lane.
          if (item.request.payload?.event?.type !== "session.deleted") await admit(item.request.session_id, deadline);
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
    // In user mode nothing goes to /bridge/v2/observe; only the `after`
    // callback (session cleanup on session.deleted) still runs.
    if (user) {
      after?.();
      return;
    }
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
    async config(config) { historianConfig(config); dreamer.config(config); },
    ...(dreamer.tools ? { tool: dreamer.tools } : {}),
    event(input) {
      const event = input?.event;
      const sessionID = eventSession(event);
      // Historian and dreamer children are never MC-bridged, so there is nothing
      // to delete. A child with its own MC binding must use that binding instead.
      if (historian.children.has(sessionID) || event?.properties?.info?.title?.startsWith("thalamus-historian:")) return;
      if (dreamer.owns(sessionID, event)) return;
      shim.event(event, sessionID);
      if (event?.type === "session.created") startAdmission(sessionID);
      if (event?.type === "session.created" || event?.type === "session.updated") material.info(event.properties?.info);
      const state = sessions.get(sessionID);
      if (state?.lane || state?.pending) {
        try {
          const snapshot = structuredClone(event);
          void hostFact(sessionID, (facts) => facts.event(snapshot));
        } catch {
          // Non-data events cannot supply facts; the ordinary observer reports loss.
        }
      }
      const after = event?.type === "session.deleted" ? () => sessionDeleted(sessionID) : undefined;
      observe("event", sessionID, { event }, after);
    },
    "chat.message"(input, output) {
      if (historian.children.has(input?.sessionID) || dreamer.owns(input?.sessionID)) return;
      material.message(input?.sessionID, output);
      startAdmission(input?.sessionID);
      observe("chat.message", input?.sessionID, { input, output });
    },
    async "chat.params"(input) {
      if (historian.children.has(input?.sessionID) || dreamer.owns(input?.sessionID)) return;
      if (sessions.get(input?.sessionID)?.runnerManaged) return shim.params(input);
      // Preparation has already copied the system strings into provider messages
      // (or OAuth instructions). This is a refusal barrier, not a rewrite seam.
      const step = material.request(input);
      // A title or compaction request is not the conversation's model request:
      // its small model and its reply must not reach MC as the session's. It
      // creates no assistant message (session/prompt.ts:224-243), so no
      // provider_response fact can come from it either.
      if (sideRequest(input)) return;
      const state = sessions.get(input?.sessionID);
      if ((mcOwnsHistory || state?.managed) && !step?.managed) {
        // Unlike observational hostFact tasks, this rejection must reach
        // OpenCode: the provider must never see an unmanaged conversation.
        diagnostic("THALAMUS_MODEL_SEND_REFUSED", "chat.params", undefined, "system_missing");
        throw refusal("chat.params", "THALAMUS_MODEL_SEND_REFUSED", failure("system_missing"), "system_missing");
      }
      return hostFact(input?.sessionID, async (facts, lane) => {
        facts.model(input);
        if (!step) return;
        if (!step.claim) {
          // Unbind the earlier attempt's material from this request's usage fact.
          await facts.request(undefined, async () => {});
          return;
        }
        const envelope = await requestMaterial(step, openCodeClient, { unobservedTools: consumesUnobservedTools });
        const resolved = resolvedModel(input.model);
        const marker = await lane.advance(input.sessionID, {
          messages: step.claim.messages,
          model: resolved ? `${resolved.model.providerID}/${resolved.model.modelID}` : undefined,
          contextWindow: resolved?.contextWindow,
          ...(envelope ? { material: envelope } : {}),
        });
        report({ code: "THALAMUS_MC_MARKER", ...marker });
      });
    },
    "experimental.chat.system.transform"(input, output) {
      if (historian.children.has(input?.sessionID) || dreamer.owns(input?.sessionID)) return;
      if (sessions.get(input?.sessionID)?.runnerManaged) return shim.system(settings, input, output);
      if (!sessions.get(input?.sessionID)?.admitted) shim.capture(input, output);
      // The agent name is absent here. Keep this request's exact system array.
      // For a Magic Context-owned conversation, ask Magic Context for system
      // guidance and replace these strings in place once its adapter has
      // returned this step's message view. If the view has not returned yet,
      // defer replacement to the following messages hook.
      const request = material.system(input?.sessionID, output, input?.model);
      const state = sessions.get(input?.sessionID);
      if (request?.manage && request.ready && (mcOwnsHistory || state?.managed)) {
        return managedSystem(input.sessionID, input, request).catch((error) => {
          material.rejectedSystem(input.sessionID, request);
          throw error;
        });
      }
    },
    "experimental.chat.messages.transform"(_input, output) {
      // Take this step's tool definitions before any await, for every session.
      const definitions = material.rotate(output?.messages?.[0]?.info?.sessionID);
      if (output?.messages?.length && output.messages.every((m) => historian.children.has(m.info?.sessionID))) return;
      if (dreamer.ownsMessages(output?.messages)) return dreamer.step(output.messages);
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
        if (state.runnerManaged) return shim.step(settings, sessionID, output.messages);
        if (!state.lane) return;
        const window = [...output.messages];
        try {
          const result = await state.lane.transform({ session: sessionID, messages: output.messages, kind: state.firstStep ? "bootstrap" : "ordinary" });
          if (sessions.get(sessionID) !== state || !state.lane) {
            throw refusal("experimental.chat.messages.transform", "THALAMUS_MODEL_SEND_REFUSED", failure("admission_failed"), "admission_failed");
          }
          if (!material.claim(sessionID, definitions, window)) throw failure("system_missing");
          // The operator's build retains the system-prompt strings for the
          // provider in one array (vo), also referenced by request.system.
          // The function that joins the tail strings (Ur) updates that array
          // in place. The model processor (ge.process) reads the same array
          // only after this hook returns. Magic Context's adapter has returned
          // this step's message view and receipt, so ask Magic Context for the
          // system-prompt instructions that accompany that view and replace
          // request.system's strings in place with the accepted answer.
          const request = material.deferred(sessionID, definitions);
          if (request) await managedSystem(sessionID, { sessionID, model: request.model }, request);
          // OpenCode serializes the existing output.messages array, so replace its contents in place.
          output.messages.splice(0, output.messages.length, ...result.view);
          state.firstStep = false;
          report({ code: "THALAMUS_MC_STEP", kind: result.kind, last_failure: result.lastFailure });
          observe("event", sessionID, { magic_context: { last_failure: result.lastFailure, kind: result.kind } });
        } catch (error) {
          const kind = typeof error.kind === "string" && /^[a-z_]{1,32}$/.test(error.kind) ? error.kind : "unknown";
          const lastFailure = error.lastFailure ?? mcFailureCode(error, "magic_context_step_refused");
          report({ code: "THALAMUS_MC_STEP", kind, last_failure: lastFailure });
          observe("event", sessionID, { magic_context: { last_failure: lastFailure, kind } });
          throw error;
        }
      }).catch((error) => {
        material.failed(output?.messages?.[0]?.info?.sessionID, definitions);
        throw error;
      });
    },
    async "experimental.session.compacting"(input) {
      if (historian.children.has(input?.sessionID)) throw failure("THALAMUS_HISTORIAN_COMPACTION_REFUSED");
      if (dreamer.owns(input?.sessionID)) throw failure("THALAMUS_DREAMER_COMPACTION_REFUSED");
      if (!mcOwnsHistory && !sessions.get(input?.sessionID)?.lane) return;
      // Native summarization would replace history outside Magic Context's record.
      // Refuse it while the selected provider owns the conversation.
      try {
        await admit(identity(input?.sessionID), now() + DEADLINE_MS);
      } finally {
        const error = failure("THALAMUS_MODEL_SEND_REFUSED");
        error.retryable = true;
        throw error;
      }
    },
    "tool.execute.before"(input, output) {
      if (historian.children.has(input?.sessionID)) throw failure("THALAMUS_HISTORIAN_TOOL_REFUSED");
      if (dreamer.owns(input?.sessionID)) return dreamer.fence(input);
      return gate("tool.execute.before", "THALAMUS_TOOL_REFUSED", () => {
        if (!output?.args || typeof output.args !== "object" || Array.isArray(output.args)) {
          throw failure("invalid_payload");
        }
        return {
          sessionID: identity(input?.sessionID),
          payload: { tool: identity(input?.tool), call_id: identity(input?.callID), args: output.args },
        };
      }, (_sessionID, state) => state.lane?.facts.beforeTool(input, output));
    },
    "tool.execute.after"(input, output) {
      if (historian.children.has(input?.sessionID) || dreamer.owns(input?.sessionID)) return;
      observe("tool.execute.after", input?.sessionID, { input, output });
      void hostFact(input?.sessionID, (facts) => facts.afterTool(input));
    },
  };
  // Every registry tool passes through `tool.definition` once per model step
  // (OpenCode v1.18.35 tool/registry.ts:310-339). The launcher sets
  // THALAMUS_MAGIC_CONTEXT_HOST_RUNNER only when Magic Context manages this
  // launch's history. Then record each call, without changing it: those calls
  // are the only record of which tools a request carries, and Magic Context
  // needs the complete list before it moves the native compaction marker.
  if (mcOwnsHistory) {
    hooks["tool.definition"] = (input, output) => material.definition(input, output, undefined);
    material.observe();
  }

  return {
    hooks,
    async initializeNativeTools() {
      try {
        const lane = await nativeTools({ settings, env, now, admit: (sessionID) => admit(sessionID, now() + DEADLINE_MS) });
        if (lane) {
          const { "tool.definition": define, ...rest } = lane;
          Object.assign(hooks, rest, dreamer.tools ? { tool: { ...rest.tool, ...dreamer.tools } } : {}, {
            "tool.definition"(input, output) {
              define(input, output);
              // The native handler has just set a fresh schema object for its
              // own tools; only those schemas count as observed.
              material.definition(input, output, Object.hasOwn(rest.tool, input?.toolID) ? output?.jsonSchema : undefined);
            },
          });
          material.observe();
          nativeReady = true;
        }
      } catch {
        // Keep refusal hooks loaded even when catalog discovery fails. The
        // module will reject admission without the native readiness capability.
        diagnostic("THALAMUS_NATIVE_TOOLS_FAILED", "catalog", undefined, "catalog_unavailable");
      }
    },
    async idle() {
      if (active) await new Promise((resolve) => waiters.push(resolve));
      await Promise.all([...factTasks]);
    },
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size }),
    // Used by user-bridge.mjs. For a session it leaves to other plugins, the
    // model step still closes this step's batch of recorded tool definitions
    // (memory only), so the batch is never credited to a bridged session.
    // Hidden historian child sessions created by this plugin keep the hooks'
    // existing handling (tools and compaction refused).
    rotateDefinitions: () => material.rotate(),
    ownsChild: (sessionID) => historian.children.has(sessionID),
  };
}
