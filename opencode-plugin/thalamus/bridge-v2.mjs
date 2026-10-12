import { randomUUID } from "node:crypto";
import { QUEUE_CAPACITY, SESSION_CAPACITY } from "./bridge.mjs";
import { nativeToolsV2 } from "./native-tools-v2.mjs";
import {
  DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION,
  encode, exchange, failure, settingsFromEnv, within,
} from "./transport.mjs";

// The 1.x bridge advertises its own hook names (`event`, `chat.message`). This
// entry lists the hooks it registers on OpenCode 2 instead, because the Thalamus
// harness module's admission check requires the advertised capabilities to match
// exactly the set it expects for the host version being launched.
export const CAPABILITIES_V2 = Object.freeze({
  model_send_gate: true,
  tool_gate: true,
  observe_hooks: Object.freeze(["session.prompt", "tool.execute.after"]),
  history_transform: false,
  magic_context: false,
  native_tools: false,
});

export const MODEL_SEND_REFUSED = "THALAMUS_MODEL_SEND_REFUSED";
export const TOOL_REFUSED = "THALAMUS_TOOL_REFUSED";

function identity(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) {
    throw failure("invalid_identity");
  }
  return value;
}

// OpenCode 2 hands the `context` hook model-level messages ({id, role, content}).
// Tool-result messages carry no id, so the gate reports the ids that exist, in
// order, plus the total count; history contents never leave the host here.
export function contextPayload(messages) {
  if (!Array.isArray(messages) || !messages.length) throw failure("invalid_identity");
  const ids = [];
  for (const message of messages) {
    if (!message || typeof message !== "object") throw failure("invalid_payload");
    if (message.id !== undefined && message.id !== null) ids.push(identity(message.id));
  }
  // Every primary step holds at least the admitted user message, which has an id.
  if (!ids.length) throw failure("invalid_identity");
  return { message_ids: ids, message_count: messages.length };
}

export function createBridgeV2({ env = process.env, now = () => performance.now(), report = (entry) => {
  process.stderr.write(JSON.stringify(entry) + "\n");
} } = {}) {
  let settings;
  try {
    settings = settingsFromEnv(env);
  } catch {
    // Keep the fences registered: OpenCode 2 runs turns unfenced when a plugin
    // fails to load, so a bad launch must refuse from inside the hooks instead.
  }
  // The launch marks Magic Context as the owner of this host's history. Until
  // its OpenCode 2 adapter exists the bridge cannot hand compaction to it, so
  // compaction is refused rather than summarised by the host.
  const magicContextOwnsHistory = Boolean(env.THALAMUS_MAGIC_CONTEXT_HOST_RUNNER);
  const sessions = new Map();
  const queue = [];
  const waiters = [];
  let active = false;
  let sequence = 0;
  let overflow = 0;
  let failed = 0;
  let nativeReady = false;
  const createdSessions = new Set();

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
      state = { admitted: false, pending: null };
      sessions.set(sessionID, state);
    }
    if (state.admitted) return;
    if (!state.pending) {
      state.pending = (async () => {
        const reply = await exchange(settings, "/bridge/v2/admit", {
          ...envelope(sessionID), plugin_version: PLUGIN_VERSION, opencode_version: settings.version,
          capabilities: nativeReady ? { ...CAPABILITIES_V2, native_tools: true } : CAPABILITIES_V2,
        }, now() + DEADLINE_MS, now);
        if (reply.decision === "prepare") {
          // A Magic Context binding needs an OpenCode 2 adapter this bridge does not have.
          throw failure("magic_context_unsupported");
        }
        if (reply.decision !== "allow" || reply.magic_context !== null) {
          throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
        }
        state.admitted = true;
      })().finally(() => { state.pending = null; });
    }
    await within(state.pending, deadline, now);
  }

  async function created(event) {
    if (event?.type !== "session.created") return;
    const sessionID = event?.data?.sessionID;
    if (createdSessions.has(sessionID)) return;
    if (createdSessions.size >= SESSION_CAPACITY) return;
    createdSessions.add(identity(sessionID));
    await admit(sessionID, now() + DEADLINE_MS).catch((error) => {
      const state = sessions.get(sessionID);
      if (state) state.failure = error;
      diagnostic("THALAMUS_ADMISSION_FAILED", "admission", undefined, error?.code);
    });
  }

  async function recordedAdmission(sessionID, deadline) {
    const state = sessions.get(identity(sessionID));
    if (state?.pending) await within(state.pending, deadline, now);
    if (!state?.admitted) throw state?.failure ?? failure("not_admitted");
  }

  // Any failure, including a bug in this function, becomes a thrown refusal:
  // OpenCode 2 fails the step with zero model calls when `context` throws, and
  // turns a throw in `execute.before` into the tool's error result.
  async function gate(hook, marker, prepare) {
    const deadline = now() + DEADLINE_MS;
    try {
      const { sessionID, payload } = prepare();
      await recordedAdmission(sessionID, deadline);
      const reply = await exchange(settings, "/bridge/v2/hook", {
        ...envelope(sessionID), hook, payload,
      }, deadline, now);
      if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
    } catch (cause) {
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
          await recordedAdmission(item.request.session_id, deadline);
          const reply = await exchange(settings, "/bridge/v2/observe", {
            ...item.request, loss: { overflow, failed },
          }, deadline, now);
          if (reply.accepted !== true) throw failure("invalid_reply");
        } catch (error) {
          failed++;
          diagnostic("THALAMUS_OBSERVE_FAILED", item.request.hook, item.request.sequence, error?.code);
        }
      }
    } finally {
      active = false;
      for (const resolve of waiters.splice(0)) resolve();
    }
  }

  // Observations are best effort and never block or fail the host's hook; loss
  // is counted, reported to stderr and attached to later deliveries.
  function observe(hook, sessionID, payload) {
    const seq = ++sequence;
    try {
      identity(sessionID);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_UNROUTABLE", hook, seq, "invalid_identity");
      return;
    }
    if (queue.length >= QUEUE_CAPACITY) {
      overflow++;
      diagnostic("THALAMUS_OBSERVE_OVERFLOW", hook, seq, "queue_capacity");
      return;
    }
    try {
      // Snapshot before returning to OpenCode; the host may mutate the event afterwards.
      const request = JSON.parse(encode({ ...envelope(sessionID), hook, payload, sequence: seq }));
      queue.push({ request });
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", hook, seq, "invalid_payload");
      return;
    }
    if (!active) void drain();
  }

  function observeSafely(hook, read) {
    try {
      const { sessionID, payload } = read();
      observe(hook, sessionID, payload);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", hook, undefined, "invalid_payload");
    }
  }

  const hooks = {
    // Prompts observe an existing admission; they cannot repair failed creation
    // admission, since the runner must admit before handing over any prompt.
    prompt(event) {
      observeSafely("session.prompt", () => {
        const sessionID = event?.sessionID;
        return { sessionID, payload: event };
      });
    },
    // session.hook("context"): runs before every primary model step.
    context(event) {
      return gate("session.context", MODEL_SEND_REFUSED, () => ({
        sessionID: identity(event?.sessionID),
        payload: contextPayload(event?.messages),
      }));
    },
    // tool.hook("execute.before"): runs before built-in, plugin and code-mode tools.
    "execute.before"(event) {
      return gate("tool.execute.before", TOOL_REFUSED, () => {
        const input = event?.input;
        if (!input || typeof input !== "object" || Array.isArray(input)) throw failure("invalid_payload");
        return {
          sessionID: identity(event?.sessionID),
          payload: { tool: identity(event?.tool), call_id: identity(event?.id), args: input },
        };
      });
    },
    "execute.after"(event) {
      observeSafely("tool.execute.after", () => ({ sessionID: event?.sessionID, payload: event }));
    },
    // session.hook("compaction"): a manual compaction, or an automatic one when
    // the launch left `compaction.auto` on. While Magic Context owns history a
    // host summary would replace history outside Magic Context's record, so the
    // hook throws. Otherwise it returns without setting `event.result`, which
    // lets the host summarise with its own model.
    async compaction() {
      if (!magicContextOwnsHistory) return;
      const error = failure(MODEL_SEND_REFUSED);
      error.retryable = true;
      error.reason = "magic_context_owns_history";
      throw error;
    },
  };

  return {
    hooks,
    created,
    async initializeNativeTools(toolDomain) {
      try {
        const lane = await nativeToolsV2({ settings, env, now, admit: (sessionID) => recordedAdmission(sessionID, now() + DEADLINE_MS) });
        if (lane) {
          await toolDomain.transform(lane.transform);
          nativeReady = true;
        }
      } catch {
        // Discovery failed, but the gate hooks (context, execute.before) stay
        // registered. Admission then reports native_tools:false, which the module
        // refuses for a launch that requires native tools.
        diagnostic("THALAMUS_NATIVE_TOOLS_FAILED", "catalog", undefined, "catalog_unavailable");
      }
    },
    idle: () => active ? new Promise((resolve) => waiters.push(resolve)) : Promise.resolve(),
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size, nativeReady }),
  };
}

// The OpenCode 2 `setup` body. The refusing hooks (context, execute.before,
// compaction) register first, before any network work, so a slow or failing
// native-tool discovery never leaves a window in which the host could send a
// step without them.
export async function setupV2(ctx, options) {
  // OpenCode instantiates the plugin again when a prompt enters another project
  // location. A session may already have been created by the server's initial
  // instance, so all instances in this private, single-credential host share its
  // recorded admissions and observation sequence; gates never admit on their own.
  const bridge = options?.bridge ?? (options ? createBridgeV2(options) :
    (globalThis[Symbol.for("thalamus.bridge.opencode2")] ??= createBridgeV2()));
  await ctx.session.hook("context", bridge.hooks.context);
  await ctx.tool.hook("execute.before", bridge.hooks["execute.before"]);
  await ctx.session.hook("compaction", bridge.hooks.compaction);
  await ctx.session.hook("prompt", bridge.hooks.prompt);
  await ctx.tool.hook("execute.after", bridge.hooks["execute.after"]);
  await bridge.initializeNativeTools(ctx.tool);
  // The Promise plugin API exposes an async iterable. Subscribe before setup
  // returns so a module-created session admits without an unfenced bootstrap prompt.
  if (ctx.event?.subscribe) {
    void (async () => {
      for await (const event of ctx.event.subscribe()) await bridge.created(event);
    })().catch(() => {});
  }
  return bridge;
}
